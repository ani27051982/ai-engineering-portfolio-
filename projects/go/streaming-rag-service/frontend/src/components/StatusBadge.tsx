import type { DocumentRecord, DocumentStatus } from '../api/types';
import { Badge, type Tone } from './ui';

const statusTone: Record<DocumentStatus, Tone> = {
  indexed: 'green',
  queued: 'blue',
  failed: 'red',
};

export function StatusBadge({ doc }: { doc: Pick<DocumentRecord, 'status' | 'error'> }) {
  return (
    <Badge tone={statusTone[doc.status]} title={doc.error}>
      {doc.status}
    </Badge>
  );
}
