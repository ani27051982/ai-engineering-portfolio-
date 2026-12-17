// Vitest setup for the admin frontend: jest-dom matchers and cleanup of the DOM
// and sessionStorage.
//
// Author: Animesh Kumar Dubey

import '@testing-library/jest-dom/vitest';
import { cleanup } from '@testing-library/react';
import { afterEach } from 'vitest';

afterEach(() => {
  cleanup();
  sessionStorage.clear();
});
