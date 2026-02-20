#!/usr/bin/env perl
use strict;
use warnings;
use Redis;
use Time::HiRes qw(usleep gettimeofday);

my $host     = $ENV{UPSTASH_REDIS_HOST}     or die "UPSTASH_REDIS_HOST is required\n";
my $port     = $ENV{UPSTASH_REDIS_PORT}     || 6379;
my $password = $ENV{UPSTASH_REDIS_PASSWORD} or die "UPSTASH_REDIS_PASSWORD is required\n";

my $server      = "$host:$port";
my $counter_key = $ENV{COUNTER_KEY}      || 'test_counter';
my $lock_key    = "${counter_key}_lock";
my $count       = $ARGV[0] || $ENV{INCREMENT_COUNT} || 10;

die "INCREMENT_COUNT must be a positive integer\n" unless $count =~ /^\d+$/ && $count > 0;

sub connect_redis {
    return Redis->new(
        server          => $server,
        password        => $password,
        ssl             => 1,
        SSL_verify_mode => 0,
    );
}

sub ts { sprintf("[%.3f]", (gettimeofday())[0] + (gettimeofday())[1] / 1_000_000) }

# Numbering.pm と同じロック手法でインクリメントを試みる
# 失敗時はリトライ (Numbering.pm の pop() はリトライなしで die するが、衝突観察のためリトライを追加)
sub try_increment {
    my ($worker_id, $redis, %opt) = @_;
    my $hold_sec  = $opt{hold_sec}  // 0;       # ロック保持時間 (秒)
    my $max_retry = $opt{max_retry} // 0;       # リトライ上限 (0 = リトライなし)
    my $retry_us  = $opt{retry_us}  // 300_000; # リトライ間隔 (マイクロ秒)

    for my $attempt (1 .. $max_retry + 1) {
        printf "%s [Worker %d] attempt=%d  SET %s NX EX 60 ...\n",
            ts(), $worker_id, $attempt, $lock_key;

        # Numbering.pm の pop() と同じアトミックロック取得
        if ($redis->set($lock_key, "worker${worker_id}-$$", 'nx', 'ex', 60)) {
            printf "%s [Worker %d] -> lock ACQUIRED\n", ts(), $worker_id;

            # 意図的に遅延させて他ワーカーを衝突させる
            usleep($hold_sec * 1_000_000) if $hold_sec > 0;

            my $val = $redis->incr($counter_key);
            $redis->del($lock_key);

            printf "%s [Worker %d] -> incremented counter = %d, lock RELEASED\n",
                ts(), $worker_id, $val;
            return $val;
        } else {
            my $holder = $redis->get($lock_key) // '(unknown)';
            printf "%s [Worker %d] -> CONFLICT!  lock held by [%s]\n",
                ts(), $worker_id, $holder;

            last unless $max_retry > 0 && $attempt <= $max_retry;
            printf "%s [Worker %d] -> retry in %.0f ms ...\n",
                ts(), $worker_id, $retry_us / 1000;
            usleep($retry_us);
        }
    }

    printf "%s [Worker %d] -> gave up after %d attempt(s)\n",
        ts(), $worker_id, $max_retry + 1;
    return undef;
}

# ===================================================================
# 初期化
# ===================================================================
my $redis = connect_redis();
$redis->del($lock_key);
$redis->del($counter_key);
printf "=== UpStash Conflict Test ===\n";
printf "server=%s  counter=%s  count=%d\n\n", $server, $counter_key, $count;

# ===================================================================
# Phase 1: 強制衝突
#   メインプロセスがロックを保持したまま 2 ワーカーを起動し
#   どちらも取得できないことを確認する
# ===================================================================
printf "--- Phase 1: Forced Collision (main holds lock) ---\n";
printf "%s [Main] pre-acquiring lock to guarantee collision ...\n", ts();
$redis->set($lock_key, "MAIN-$$", 'nx', 'ex', 30);

my @pids;
for my $id (1, 2) {
    my $pid = fork() // die "fork failed: $!";
    if ($pid == 0) {                            # 子プロセス
        my $r = connect_redis();
        for my $i (1 .. $count) {
            printf "%s [Worker %d] round %d/%d\n", ts(), $id, $i, $count;
            try_increment($id, $r, max_retry => 0); # リトライなし -> 即衝突
        }
        exit 0;
    }
    push @pids, $pid;
}
waitpid($_, 0) for @pids;

printf "%s [Main] releasing lock ...\n\n", ts();
$redis->del($lock_key);

# ===================================================================
# Phase 2: 競合レース (リトライなし)
#   2 ワーカーが同時に起動し、各ラウンドでどちらか一方だけが成功する
# ===================================================================
printf "--- Phase 2: Race Without Retry (one winner, one loser per round) ---\n";

@pids = ();
for my $id (1, 2) {
    my $pid = fork() // die "fork failed: $!";
    if ($pid == 0) {
        my $r = connect_redis();
        for my $i (1 .. $count) {
            printf "%s [Worker %d] round %d/%d\n", ts(), $id, $i, $count;
            # Worker 1 は取得後 500ms 保持して Worker 2 を確実に衝突させる
            my %opt = $id == 1
                ? (hold_sec => 0.5, max_retry => 0)
                : (                 max_retry => 0);
            try_increment($id, $r, %opt);
        }
        exit 0;
    }
    push @pids, $pid;
}
waitpid($_, 0) for @pids;

my $after_phase2 = $redis->get($counter_key) // 0;
printf "%s [Main] counter after phase2 = %d  (expected ~%d: worker1 wins each round)\n\n",
    ts(), $after_phase2, $count;

# ===================================================================
# Phase 3: 競合レース (リトライあり)
#   両ワーカーが衝突しても再試行し、最終的に count*2 件インクリメントする
# ===================================================================
printf "--- Phase 3: Race With Retry (both eventually succeed each round) ---\n";
$redis->del($counter_key);

@pids = ();
for my $id (1, 2) {
    my $pid = fork() // die "fork failed: $!";
    if ($pid == 0) {
        my $r = connect_redis();
        for my $i (1 .. $count) {
            printf "%s [Worker %d] round %d/%d\n", ts(), $id, $i, $count;
            # Worker 1 は 500ms 保持して Worker 2 を一度衝突させる
            my %opt = $id == 1
                ? (hold_sec => 0.5, max_retry => 10, retry_us => 300_000)
                : (                 max_retry => 10, retry_us => 300_000);
            try_increment($id, $r, %opt);
        }
        exit 0;
    }
    push @pids, $pid;
}
waitpid($_, 0) for @pids;

my $final = $redis->get($counter_key) // 0;
printf "%s [Main] counter after phase3 = %d  (expected %d: both workers * %d rounds)\n\n",
    ts(), $final, $count * 2, $count;

printf "=== Done ===\n";