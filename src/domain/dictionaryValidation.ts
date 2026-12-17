export function validateDictionaryName(name: string): void {
  if (!name || typeof name !== 'string')
    throw new Error('Dictionary name must be a non-empty string');

  if (name.includes('\0'))
    throw new Error('Dictionary name must not contain null bytes');
}
