<?php
return ['default' => 'array', 'stores' => [
    'array' => ['driver' => 'array'],
    // LocalCacheE2ETest: a channel of its own per run, over the Redis of `database.redis.default`.
    'local' => [
        'driver' => 'local',
        'pubsub' => (bool) env('LOCAL_CACHE_PUBSUB', false),
        'channel' => env('LOCAL_CACHE_CHANNEL'),
    ],
]];
