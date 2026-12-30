package org.swisspush.reststorage.migration.tasks;

/**
 * The migration lock as seen by a running {@link Task}, handed in by {@code MigrateTool}.
 *
 * <p>A task must stop writing as soon as {@link #isHeld()} returns false: another instance may own the lock (and
 * run the same task) from then on. Writes that must only ever happen while the lock is held, like a permanent
 * completion flag, can be made conditional on the lock still holding {@link #token()} in the same Lua script,
 * provided the written key is in the same hash slot as {@link #lockKey()}.</p>
 */
public interface MigrationLease {

    /**
     * @return false once the lock is lost, or may already have expired, since its TTL was not confirmed to be
     * extended in time; never true again afterwards
     */
    boolean isHeld();

    /**
     * @return the Redis key of the migration lock
     */
    String lockKey();

    /**
     * @return the value the lock holds as long as it is owned by this run
     */
    String token();
}
