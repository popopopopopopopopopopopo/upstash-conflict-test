#!/usr/bin/env perl
use strict;
use warnings;
use Redis;
use Time::HiRes qw(usleep gettimeofday);
use POSIX qw(WNOHANG);

# ===================================================================
# 設定
# ===================================================================
my $host     = $ENV{UPSTASH_REDIS_HOST}     or die "UPSTASH_REDIS_HOST is required\n";
my $port     = $ENV{UPSTASH_REDIS_PORT}     || 6379;
my $password = $ENV{UPSTASH_REDIS_PASSWORD} or die "UPSTASH_REDIS_PASSWORD is required\n";

my $server      = "$host:$port";
my $counter_key = $ENV{COUNTER_KEY} || 'numbering_pop_test';
my $result_key  = "${counter_key}_results";  # 子プロセスの結果収集用 Redis list

my $total       = $ARGV[0] || 100;   # 総 pop 試行回数
my $concurrency = $ARGV[1] || 5;     # 最大同時並列数
my $hold_us     = $ARGV[2] // 50_000; # ロック保持時間 (μs) — 衝突させやすくするための遅延

use constant {
    SEQUENTIAL_MIN => 1,
    SEQUENTIAL_MAX => 90_000_000,
};

# ===================================================================
# ユーティリティ
# ===================================================================
sub connect_redis {
    return Redis->new(
        server          => $server,
        password        => $password,
        ssl             => 1,
        SSL_verify_mode => 0,
    );
}

sub ts {
    my @t = gettimeofday();
    return sprintf("[%d.%03d]", $t[0], $t[1] / 1000);
}

# ===================================================================
# Numbering.pm の pop() を概念的に再現
#
#   Numbering.pm との違い:
#     - 衝突時は die せずログを出して undef を返す
#       (本番は即 die だが、並列で叩きまくる観点からログを残して続行)
#     - 衝突を起こしやすくするため、ロック保持中に $hold_us 待機
# ===================================================================
sub numbering_pop {
    my ($redis, $key, $worker_id, $hold_us) = @_;
    my $lock_key = "${key}_lock";

    if ($redis->set($lock_key, "worker${worker_id}-$$", 'nx', 'ex', 60)) {
        usleep($hold_us) if $hold_us > 0;   # 意図的遅延で他ワーカーを衝突させる

        my $t0     = gettimeofday();
        my $number = $redis->incr($key);
        my $incr_ms = (gettimeofday() - $t0) * 1000;

        if ($number > SEQUENTIAL_MAX) {
            $number = SEQUENTIAL_MIN;
            $redis->set($key, $number);
        }
        $redis->del($lock_key);

        printf "%s [Worker %03d] LOCK ACQUIRED -> number=%d, incr=%.2fms, lock RELEASED\n",
            ts(), $worker_id, $number, $incr_ms;
        return ($number, $incr_ms);
    } else {
        # Numbering.pm 本来の挙動: "specified key has been locked." で die
        # ここでは並列テストとしてログ出力のみで終了
        my $holder = $redis->get($lock_key) // '(unknown)';
        printf "%s [Worker %03d] CONFLICT! lock held by [%s] -> skip\n",
            ts(), $worker_id, $holder;
        return undef;
    }
}

# ===================================================================
# 初期化
# ===================================================================
my $redis = connect_redis();
$redis->del("${counter_key}_lock");
$redis->del($counter_key);
$redis->del($result_key);

printf "=== Numbering.pm pop() 並列衝突テスト ===\n";
printf "server=%s\n", $server;
printf "key=%s  total=%d  concurrency=%d  hold=%.1fms\n\n",
    $counter_key, $total, $concurrency, $hold_us / 1000;

# ===================================================================
# 並列実行: concurrency を上限に total 回 pop() を試みる
# ===================================================================
my @active_pids;
my $launched = 0;

while ($launched < $total || @active_pids) {

    # 空きスロットがある間は fork してワーカー起動
    while (scalar(@active_pids) < $concurrency && $launched < $total) {
        $launched++;
        my $worker_id = $launched;

        my $pid = fork() // die "fork failed: $!\n";
        if ($pid == 0) {
            # --- 子プロセス ---
            my $r = connect_redis();
            my ($num, $incr_ms) = numbering_pop($r, $counter_key, $worker_id, $hold_us);

            my $entry = defined $num ? sprintf("OK:%d:%.2f", $num, $incr_ms) : "CONFLICT";
            $r->rpush($result_key, "${worker_id}:${entry}");
            exit 0;
        }

        push @active_pids, $pid;
    }

    # 終了した子プロセスを回収
    @active_pids = grep { waitpid($_, WNOHANG) == 0 } @active_pids;

    usleep(5_000) if @active_pids >= $concurrency;  # 5ms ポーリング
}

waitpid($_, 0) for @active_pids;

# ===================================================================
# 結果集計と検証
# ===================================================================
printf "\n%s [Main] all workers done.\n\n", ts();

my @raw = $redis->lrange($result_key, 0, -1);

my @ok_numbers;
my @ok_incr_ms;
my @conflict_workers;

for my $entry (@raw) {
    my ($wid, $status, $num, $incr_ms) = split(/:/, $entry, 4);
    if ($status eq 'OK') {
        push @ok_numbers, int($num);
        push @ok_incr_ms, $incr_ms + 0;
    } else {
        push @conflict_workers, int($wid);
    }
}

# 重複チェック
my %seen;
my @duplicates = grep { $seen{$_}++ } @ok_numbers;
my @sorted_nums = sort { $a <=> $b } @ok_numbers;

printf "=== 結果サマリ ===\n";
printf "総試行数         : %d\n", $total;
printf "pop 成功         : %d\n", scalar @ok_numbers;
printf "CONFLICT (skip)  : %d\n", scalar @conflict_workers;
printf "合計             : %d  %s\n",
    scalar(@ok_numbers) + scalar(@conflict_workers),
    (scalar(@ok_numbers) + scalar(@conflict_workers) == $total) ? '(= 総試行数 OK)' : '(NG! 総試行数と不一致)';
printf "\n";
printf "連番重複チェック : %s\n",
    @duplicates ? sprintf("NG! 重複番号: %s", join(", ", @duplicates))
                : "OK (重複なし)";

if (@sorted_nums) {
    my $incr_total = 0;
    $incr_total += $_ for @ok_incr_ms;
    my $incr_avg  = $incr_total / scalar @ok_incr_ms;
    my $incr_min  = (sort { $a <=> $b } @ok_incr_ms)[0];
    my $incr_max  = (sort { $b <=> $a } @ok_incr_ms)[0];

    printf "取得番号 (昇順)  : %s\n", join(", ", @sorted_nums);
    printf "min=%d  max=%d  件数=%d\n", $sorted_nums[0], $sorted_nums[-1], scalar @sorted_nums;
    printf "INCR レイテンシ  : avg=%.2fms  min=%.2fms  max=%.2fms\n",
        $incr_avg, $incr_min, $incr_max;
}

if (@conflict_workers) {
    printf "衝突ワーカー     : %s\n",
        join(", ", map { sprintf("%03d", $_) } sort { $a <=> $b } @conflict_workers);
}

printf "\n";
my $pass = !@duplicates
        && (scalar(@ok_numbers) + scalar(@conflict_workers) == $total)
        && scalar(@ok_numbers) > 0
        && scalar(@conflict_workers) > 0;

if ($pass) {
    printf "*** PASS ***\n";
    printf "  - 連番は重複なく採番されました\n";
    printf "  - 同時 pop は正しく弾かれました (CONFLICT=%d 件)\n", scalar @conflict_workers;
} else {
    printf "*** FAIL ***\n";
    printf "  - 重複: %s\n",      @duplicates      ? join(", ", @duplicates) : "なし";
    printf "  - 衝突件数: %d\n",  scalar @conflict_workers;
    printf "  ヒント: 衝突が 0 件の場合は hold_us (第3引数) を増やしてください\n"
        unless @conflict_workers;
}

$redis->del($result_key);
printf "\n=== Done ===\n";
