// React select that lists the collections the API knows, used on the search and
// ask pages.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';

import { listCollections } from '../api/vse';
import { inputClass } from './ui';

/** A select of the collections the API knows, for the search and ask screens. */
export function CollectionPicker({
  value,
  onChange,
  textOnly = false,
}: {
  value: string;
  onChange: (name: string) => void;
  textOnly?: boolean;
}) {
  const cols = useQuery({
    queryKey: ['collections'],
    queryFn: ({ signal }) => listCollections(signal),
  });
  const options = (cols.data ?? []).filter((c) => !textOnly || c.embedder);
  return (
    <select
      id="collection"
      className={inputClass}
      value={value}
      onChange={(e) => onChange(e.target.value)}
      disabled={cols.isPending}
    >
      <option value="" disabled>
        {cols.isError
          ? 'could not load collections'
          : options.length
            ? 'choose a collection'
            : 'no collections'}
      </option>
      {options.map((c) => (
        <option key={c.name} value={c.name}>
          {c.name} ({c.embedder ? 'text' : `${c.dimension}-d vectors`}, {c.metric})
        </option>
      ))}
    </select>
  );
}
