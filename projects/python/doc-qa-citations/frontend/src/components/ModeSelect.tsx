// Retrieval mode picker that offers only the modes the API's health check says
// it accepts.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';

import { getHealth } from '../api/client';
import { ALL_MODES, type Mode } from '../api/types';
import { MODE_HELP } from '../lib/modes';
import { inputClass } from './ui';

/** Retrieval mode picker. Offers the modes /health says this deployment accepts; "" means
 * the server default (ASK_MODE), which only /ask has. */
export function ModeSelect({
  value,
  onChange,
  allowDefault,
  id,
}: {
  value: Mode | '';
  onChange: (mode: Mode | '') => void;
  allowDefault: boolean;
  id: string;
}) {
  const health = useQuery({ queryKey: ['health'], queryFn: getHealth });
  const modes = health.data?.modes ?? ALL_MODES.filter((m) => !m.startsWith('pg'));
  return (
    <select
      id={id}
      className={inputClass}
      value={value}
      onChange={(e) => onChange(e.target.value as Mode | '')}
    >
      {allowDefault && (
        <option value="">Server default{health.data ? ` (${health.data.ask_mode})` : ''}</option>
      )}
      {modes.map((m) => (
        <option key={m} value={m}>
          {m}: {MODE_HELP[m]}
        </option>
      ))}
    </select>
  );
}
