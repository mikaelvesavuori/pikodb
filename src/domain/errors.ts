export function isAlreadyExistsError(error: unknown): boolean {
  return getErrorCode(error) === 'EEXIST';
}

export function isNotFoundError(error: unknown): boolean {
  return getErrorCode(error) === 'ENOENT';
}

export function getErrorCode(error: unknown): string | undefined {
  return error && typeof error === 'object' && 'code' in error
    ? String((error as { code: unknown }).code)
    : undefined;
}

export function formatError(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
