// Who is signed in, for every page below the session gate, and the addresses of the sign-in
// gateway.
//
// Author: Animesh Kumar Dubey

import { createContext, useContext } from 'react';

import type { Me, Role } from '../api/types';

export const ME = ['me'];

/** What the pages assume without a gate above them: this computer, no sign-in, every role. */
export const LOCAL_USER: Me = {
  sign_in: false,
  name: 'local',
  full_name: 'Local user',
  roles: ['auditor', 'payments-operator', 'finance', 'admin'],
  merchant_id: null,
};

export const MeContext = createContext<Me>(LOCAL_USER);

/**
 * The roles only decide what the page offers. What somebody may really do is decided by the API,
 * for every request.
 */
export const useMay = (role: Role): boolean => useContext(MeContext).roles.includes(role);

/** The gateway goes to Keycloak from here and comes back to the same page. */
export const signInAddress = (returnTo: string): string =>
  `/auth/sign-in?returnTo=${encodeURIComponent(returnTo)}`;

/** Why nobody is signed in: never was, signed out, signed out here but not in Keycloak, or it ended. */
export type SignedOut = 'nobody' | 'signed-out' | 'signed-out-here' | 'ended';
