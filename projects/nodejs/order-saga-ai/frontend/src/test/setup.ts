// Vitest setup that loads jest-dom matchers and cleans up the DOM and session
// storage after each test.
//
// Author: Animesh Kumar Dubey

import '@testing-library/jest-dom/vitest';
import { cleanup } from '@testing-library/react';
import { afterEach } from 'vitest';

afterEach(() => {
  cleanup();
  sessionStorage.clear();
});
