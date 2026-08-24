package com.example.nats.api;

/**
 * Lifecycle and activity state of a queue within the distributed fair round-robin dispatcher.
 */
public enum QueueState {
    /** Queue has no messages available and is currently backed off. */
    EMPTY,

    /** Queue has moderate message volume (warm). */
    WARM,

    /** Queue has heavy message backlog / high publishing rate (hot). */
    HOT,

    /** Queue has recently received or dequeued a message and is actively polled. */
    ACTIVE,

    /** Queue temporarily dormant to prevent empty spin overhead. */
    DORMANT
}
