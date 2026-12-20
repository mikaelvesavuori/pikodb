import { open, rename, unlink, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';

export async function atomicWriteFile(
  filePath: string,
  buffer: Buffer,
  useFsync: boolean,
  mode?: number
): Promise<void> {
  const tempPath = `${filePath}.tmp.${Date.now()}.${Math.random()
    .toString(36)
    .substring(7)}`;

  try {
    await writeFile(
      tempPath,
      buffer,
      mode !== undefined ? { mode } : undefined
    );

    if (useFsync) {
      const fileHandle = await open(tempPath, 'r+');
      try {
        await fileHandle.sync();
      } finally {
        await fileHandle.close();
      }
    }

    await rename(tempPath, filePath);

    if (useFsync) await syncDirectory(dirname(filePath));
  } catch (error) {
    await unlink(tempPath).catch(() => undefined);
    throw error;
  }
}

async function syncDirectory(directory: string): Promise<void> {
  try {
    const directoryHandle = await open(directory, 'r');
    try {
      await directoryHandle.sync();
    } finally {
      await directoryHandle.close();
    }
  } catch {
    // Directory fsync is not available on every platform.
  }
}
