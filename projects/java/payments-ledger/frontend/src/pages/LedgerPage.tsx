// Ledger: the trial balance per currency (debits must equal credits), every account's cached
// balance, and the latest postings of the selected account.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useSearchParams } from 'react-router';

import { getPostings, getTrialBalance, listBalances } from '../api/client';
import type { Balance } from '../api/types';
import { Money } from '../components/Badges';
import { Badge, Card, ErrorPanel, Spinner, tdClass, thClass } from '../components/ui';
import { dateTime } from '../lib/format';

function TrialBalanceCard() {
  const tb = useQuery({ queryKey: ['trial-balance'], queryFn: getTrialBalance });
  return (
    <Card
      title="Trial balance"
      actions={
        tb.data && (
          <Badge tone={tb.data.balanced ? 'green' : 'red'}>
            {tb.data.balanced ? 'balanced' : 'NOT balanced'}
          </Badge>
        )
      }
    >
      {tb.isPending && <Spinner label="Loading trial balance" />}
      {tb.isError && <ErrorPanel error={tb.error} />}
      {tb.data && (
        <table className="min-w-full text-sm">
          <thead>
            <tr>
              <th className={thClass}>Currency</th>
              <th className={`${thClass} text-right`}>Total debits</th>
              <th className={`${thClass} text-right`}>Total credits</th>
              <th className={thClass}>Check</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {tb.data.currencies.map((c) => (
              <tr key={c.currency}>
                <td className={`${tdClass} font-semibold`}>{c.currency}</td>
                <td className={`${tdClass} text-right`}>
                  <Money minor={c.total_debits} currency={c.currency} />
                </td>
                <td className={`${tdClass} text-right`}>
                  <Money minor={c.total_credits} currency={c.currency} />
                </td>
                <td className={tdClass}>
                  <Badge tone={c.balanced ? 'green' : 'red'}>
                    {c.balanced ? 'debits = credits' : 'mismatch'}
                  </Badge>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </Card>
  );
}

function PostingsCard({ account }: { account: Balance }) {
  const postings = useQuery({
    queryKey: ['postings', account.account_id],
    queryFn: () => getPostings(account.account_id, 50),
  });
  return (
    <Card title={`Postings: ${account.code} (${account.currency})`}>
      {postings.isPending && <Spinner label="Loading postings" />}
      {postings.isError && <ErrorPanel error={postings.error} />}
      {postings.data?.postings.length === 0 && (
        <p className="text-sm text-slate-600">No postings on this account yet.</p>
      )}
      {postings.data && postings.data.postings.length > 0 && (
        <table className="min-w-full text-sm">
          <thead>
            <tr>
              <th className={thClass}>Transaction</th>
              <th className={`${thClass} text-right`}>Debit</th>
              <th className={`${thClass} text-right`}>Credit</th>
              <th className={thClass}>At</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {postings.data.postings.map((x) => (
              <tr key={x.id}>
                <td className={`${tdClass} font-mono text-xs`}>{x.transaction_id}</td>
                <td className={`${tdClass} text-right`}>
                  {x.direction === 'DEBIT' && <Money minor={x.amount} currency={x.currency} />}
                </td>
                <td className={`${tdClass} text-right`}>
                  {x.direction === 'CREDIT' && <Money minor={x.amount} currency={x.currency} />}
                </td>
                <td className={`${tdClass} text-xs text-slate-500`}>{dateTime(x.created_at)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </Card>
  );
}

export function LedgerPage() {
  const [params, setParams] = useSearchParams();
  const selected = params.get('account');
  const balances = useQuery({ queryKey: ['balances'], queryFn: listBalances });
  const account = balances.data?.find((b) => b.account_id === selected);
  return (
    <div className="space-y-6">
      <TrialBalanceCard />
      <Card title="Accounts and balances">
        <p className="mb-3 text-xs text-slate-500">
          Balance is on the account's normal side: debit minus credit for assets and expenses,
          credit minus debit for liabilities, revenue and equity. Pick an account to see its
          postings.
        </p>
        {balances.isPending && <Spinner label="Loading balances" />}
        {balances.isError && <ErrorPanel error={balances.error} />}
        {balances.data && (
          <div className="overflow-x-auto">
            <table className="min-w-full text-sm">
              <thead>
                <tr>
                  <th className={thClass}>Account</th>
                  <th className={thClass}>Type</th>
                  <th className={`${thClass} text-right`}>Debits</th>
                  <th className={`${thClass} text-right`}>Credits</th>
                  <th className={`${thClass} text-right`}>Balance</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {balances.data.map((b) => (
                  <tr
                    key={b.account_id}
                    className={b.account_id === selected ? 'bg-brand-50' : undefined}
                  >
                    <td className={tdClass}>
                      <button
                        className="font-mono text-xs text-brand-700 underline"
                        onClick={() => setParams({ account: b.account_id })}
                      >
                        {b.code} {b.currency}
                      </button>
                    </td>
                    <td className={`${tdClass} text-xs`}>{b.type}</td>
                    <td className={`${tdClass} text-right`}>
                      <Money minor={b.debit_total} currency={b.currency} />
                    </td>
                    <td className={`${tdClass} text-right`}>
                      <Money minor={b.credit_total} currency={b.currency} />
                    </td>
                    <td className={`${tdClass} text-right font-semibold`}>
                      <Money minor={b.balance} currency={b.currency} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>
      {account && <PostingsCard account={account} />}
    </div>
  );
}
