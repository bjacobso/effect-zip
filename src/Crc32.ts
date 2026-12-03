const CRC32_TABLE = new Uint32Array(256);

for (let i = 0; i < 256; i++) {
  let c = i;
  for (let bit = 0; bit < 8; bit++) {
    c = (c & 1) !== 0 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
  }
  CRC32_TABLE[i] = c >>> 0;
}

export interface Crc32Hasher {
  update(chunk: Uint8Array): Crc32Hasher;
  digest(): number;
  reset(): void;
}

export const createCrc32 = (): Crc32Hasher => {
  let crc = 0xffffffff;

  const hasher: Crc32Hasher = {
    update(chunk: Uint8Array): Crc32Hasher {
      for (let i = 0; i < chunk.byteLength; i++) {
        crc = CRC32_TABLE[(crc ^ chunk[i]!) & 0xff]! ^ (crc >>> 8);
      }
      return hasher;
    },
    digest(): number {
      return (crc ^ 0xffffffff) >>> 0;
    },
    reset(): void {
      crc = 0xffffffff;
    },
  };

  return hasher;
};

export const crc32 = (bytes: Uint8Array): number => {
  let crc = 0xffffffff;
  for (let i = 0; i < bytes.byteLength; i++) {
    crc = CRC32_TABLE[(crc ^ bytes[i]!) & 0xff]! ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
};
