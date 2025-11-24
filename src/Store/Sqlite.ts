import sqlite3 from "sqlite3";
import { Database, open } from "sqlite";
import path from "path";
import {
  AuthenticationCreds,
  AuthenticationState,
  BufferJSON,
  initAuthCreds,
  proto,
  SignalDataTypeMap,
} from "baileys";
import { CREDENTIALS } from "../Defaults";
import fs from "fs/promises";
import { queueManager } from "./QueueManager";

let db: Database<sqlite3.Database, sqlite3.Statement> | null = null;

const getDb = async () => {
  if (!db) {
    // make directory if not exists
    await fs.mkdir(path.resolve(CREDENTIALS.DIR_NAME), { recursive: true });

    db = await open({
      filename: `${path.resolve(CREDENTIALS.DIR_NAME)}/${
        CREDENTIALS.DATABASE_NAME
      }`,
      driver: sqlite3.Database,
    });

    // Create table if not exists
    await db.exec(`
    CREATE TABLE IF NOT EXISTS auth_store (
      id TEXT,
      session_id TEXT,
      category TEXT,
      value TEXT,
      PRIMARY KEY (id, session_id)
    )
  `);
  }

  return db;
};

export const useSQLiteAuthState = async (
  sessionId: string
): Promise<{ state: AuthenticationState; saveCreds: () => Promise<void> }> => {
  const database = await getDb();

  const writeData = async (id: string, category: string, data: any) => {
    return queueManager.addWriteOperation(async () => {
      await database.run(
        `
        INSERT OR REPLACE INTO auth_store (id, session_id, category, value)
        VALUES (?, ?, ?, ?)
        `,
        id,
        sessionId,
        category,
        JSON.stringify(data, BufferJSON.replacer)
      );
    });
  };

  const readData = async (id: string) => {
    return queueManager.addReadOperation(async () => {
      const row = await database.get(
        `SELECT value FROM auth_store WHERE id = ? AND session_id = ?`,
        id,
        sessionId
      );
      return row ? JSON.parse(row.value, BufferJSON.reviver) : null;
    });
  };

  const removeData = async (id: string) => {
    return queueManager.addWriteOperation(async () => {
      await database.run(
        `DELETE FROM auth_store WHERE id = ? AND session_id = ?`,
        id,
        sessionId
      );
    });
  };

  const creds: AuthenticationCreds =
    (await readData("creds")) || initAuthCreds();

  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data: { [_: string]: SignalDataTypeMap[typeof type] } = {};
          for (const id of ids) {
            let value = await readData(`${type}-${id}`);
            if (type === "app-state-sync-key" && value) {
              value = proto.Message.AppStateSyncKeyData.fromObject(value);
            }
            data[id] = value;
          }
          return data;
        },
        set: async (data) => {
          // Group all operations and execute them in sequence through queue
          const operations: Promise<void>[] = [];
          
          for (const category in data) {
            for (const id in data[category as keyof SignalDataTypeMap]) {
              const value = data[category as keyof SignalDataTypeMap]![id];
              if (value) {
                operations.push(writeData(`${category}-${id}`, category, value));
              } else {
                operations.push(removeData(`${category}-${id}`));
              }
            }
          }
          
          // Wait for all operations to complete
          await Promise.all(operations);
        },
      },
    },
    saveCreds: async () => {
      return queueManager.addWriteOperation(async () => {
        await writeData("creds", "credentials", creds);
      });
    },
  };
};

export const getSQLiteSessionIds = async () => {
  const database = await getDb();
  return queueManager.addReadOperation(async () => {
    const sessions = await database.all(
      "SELECT DISTINCT session_id FROM auth_store"
    );
    return (
      sessions as {
        session_id: string;
      }[]
    ).map((row) => row.session_id);
  });
};

// Export queue manager for external access
export { queueManager };
