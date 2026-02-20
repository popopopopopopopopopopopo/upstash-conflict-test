#!/usr/bin/env perl
use strict;
use warnings;

# Numbering.pm と同じ接続モジュール
use Redis;

# UpStash 接続設定 (環境変数から読み込み)
my $host     = $ENV{UPSTASH_REDIS_HOST}     or die "UPSTASH_REDIS_HOST is required\n";
my $port     = $ENV{UPSTASH_REDIS_PORT}     || 6379;
my $password = $ENV{UPSTASH_REDIS_PASSWORD} or die "UPSTASH_REDIS_PASSWORD is required\n";

my $server = "$host:$port";

print "Connecting to UpStash Redis: $server\n";

# Numbering.pm と同じ手法: Redis->new(server => $host)
# UpStash は TLS 必須なので ssl => 1 を追加
my $redis = Redis->new(
    server          => $server,
    password        => $password,
    ssl             => 1,
    SSL_verify_mode => 0,
);

print "Connected successfully.\n\n";

my $counter_key = $ENV{COUNTER_KEY}      || 'test_counter';
my $lock_key    = "${counter_key}_lock";
my $count       = $ARGV[0] || $ENV{INCREMENT_COUNT} || 10;

die "INCREMENT_COUNT must be a positive integer\n" unless $count =~ /^\d+$/ && $count > 0;

# 現在値確認
my $before = $redis->get($counter_key) // 0;
print "Before: counter [$counter_key] = $before\n";
print "Incrementing $count time(s)...\n\n";

# Numbering.pm の pop() と同じ排他的インクリメント手法
#   SET lockKey 1 NX EX 60  -> アトミックなロック取得
#   INCR key                 -> カウンターをインクリメント
#   DEL lockKey              -> ロック解放
for my $i (1 .. $count) {
    if ($redis->set($lock_key, 1, 'nx', 'ex', 60)) {
        my $number = $redis->incr($counter_key);
        $redis->del($lock_key);
        printf "[%d/%d] incremented -> counter = %d\n", $i, $count, $number;
    } else {
        die "[$i/$count] Failed to acquire lock: $lock_key is already locked.\n";
    }
}

my $after = $redis->get($counter_key) // 0;
printf "\nAfter:    counter [$counter_key] = %d\n", $after;
printf "Expected: %d (before=%d + count=%d)\n", $before + $count, $before, $count;
print "\nDone.\n";