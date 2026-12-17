// Author: Animesh Kumar Dubey

/**
 * Prints the SHA-256 digest to put in config/clients.json as keySha256.
 *
 *   npm run hash-key              generate a new random key and print it with its digest
 *   npm run hash-key -- <key>     print the digest of an existing key
 *   echo -n <key> | npm run hash-key -- -   read the key from stdin (keeps it out of shell history)
 */
import { readFileSync } from 'node:fs';
import { generateKey, hashKey } from '../src/clients.js';

const arg = process.argv[2];
if (arg === undefined) {
  const key = generateKey();
  console.log(`key:       ${key}`);
  console.log(`keySha256: ${hashKey(key)}`);
  console.log('Give the key to the client once; store only keySha256 in the clients file.');
} else {
  const key = arg === '-' ? readFileSync(0, 'utf8').trim() : arg;
  if (key.length < 16) {
    console.error('refusing to hash a key shorter than 16 characters');
    process.exit(2);
  }
  console.log(hashKey(key));
}
