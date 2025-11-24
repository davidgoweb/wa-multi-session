import PQueue from 'p-queue';

/**
 * Queue manager untuk mengatur concurrent database operations
 * Mencegah race conditions dan database locking issues
 */
export class SQLiteQueueManager {
  private static instance: SQLiteQueueManager;
  private writeQueue: PQueue;
  private readQueue: PQueue;

  private constructor() {
    // Write operations: hanya 1 yang berjalan pada satu waktu untuk mencegah locking
    this.writeQueue = new PQueue({
      concurrency: 1,
      autoStart: true,
      interval: 0,
      intervalCap: 1,
    });

    // Read operations: bisa berjalan secara concurrent, tapi dengan batasan
    this.readQueue = new PQueue({
      concurrency: 5, // Maksimal 5 read operations secara bersamaan
      autoStart: true,
    });
  }

  /**
   * Get singleton instance
   */
  public static getInstance(): SQLiteQueueManager {
    if (!SQLiteQueueManager.instance) {
      SQLiteQueueManager.instance = new SQLiteQueueManager();
    }
    return SQLiteQueueManager.instance;
  }

  /**
   * Add write operation to queue
   * @param operation - Function yang mengembalikan Promise
   * @param priority - Priority level (semakin rendah semakin prioritas)
   */
  public async addWriteOperation<T>(
    operation: () => Promise<T>,
    priority: number = 0
  ): Promise<T> {
    return this.writeQueue.add(operation, { priority });
  }

  /**
   * Add read operation to queue
   * @param operation - Function yang mengembalikan Promise
   * @param priority - Priority level (semakin rendah semakin prioritas)
   */
  public async addReadOperation<T>(
    operation: () => Promise<T>,
    priority: number = 0
  ): Promise<T> {
    return this.readQueue.add(operation, { priority });
  }

  /**
   * Get queue statistics
   */
  public getQueueStats() {
    return {
      writeQueue: {
        size: this.writeQueue.size,
        pending: this.writeQueue.pending,
        isPaused: this.writeQueue.isPaused,
      },
      readQueue: {
        size: this.readQueue.size,
        pending: this.readQueue.pending,
        isPaused: this.readQueue.isPaused,
      },
    };
  }

  /**
   * Pause all queues
   */
  public pauseQueues() {
    this.writeQueue.pause();
    this.readQueue.pause();
  }

  /**
   * Resume all queues
   */
  public resumeQueues() {
    this.writeQueue.start();
    this.readQueue.start();
  }

  /**
   * Clear all queues
   */
  public clearQueues() {
    this.writeQueue.clear();
    this.readQueue.clear();
  }

  /**
   * Wait for all operations to complete
   */
  public async onIdle() {
    await Promise.all([
      this.writeQueue.onIdle(),
      this.readQueue.onIdle(),
    ]);
  }
}

// Export singleton instance
export const queueManager = SQLiteQueueManager.getInstance();