// Badge components for incident severity, run status and action risk level.
//
// Author: Animesh Kumar Dubey

import type { RunStatus, Severity } from '../api/types';
import { humanize, riskTone, severityTone, statusTone } from '../lib/format';
import { Badge } from './ui';

export function SeverityBadge({ severity }: { severity: Severity | null }) {
  return severity ? (
    <Badge tone={severityTone[severity]}>{severity}</Badge>
  ) : (
    <Badge>unrated</Badge>
  );
}

export function StatusBadge({ status }: { status: RunStatus }) {
  return <Badge tone={statusTone[status]}>{humanize(status)}</Badge>;
}

export function RiskBadge({ risk }: { risk: string }) {
  return <Badge tone={riskTone(risk)}>risk {risk}</Badge>;
}
