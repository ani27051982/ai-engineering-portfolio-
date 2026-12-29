// Angular page that submits synthetic transactions for scoring and explains the
// decision and account state.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, inject, signal } from '@angular/core';
import { FormControl, FormGroup, ReactiveFormsModule, Validators } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { MatSelectModule } from '@angular/material/select';
import { RouterLink } from '@angular/router';
import { ApiProblem, toApiProblem } from '../../core/api-error';
import { AccountView, ScoreRequest, ScoreResult } from '../../core/api.models';
import { FraudApi } from '../../core/fraud-api.service';
import { Session } from '../../core/session';
import { describeReason } from '../../core/reasons';
import { DecisionPill } from '../../shared/decision-pill';
import { formatInt, formatMoney, formatMs, formatTime } from '../../shared/format';
import { Icon } from '../../shared/icon';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';
import { ScoreBar } from '../../shared/score-bar';

/** Merchant categories the model has a feature for (training/train.py). Others score with no merchant term. */
export const MERCHANT_CATEGORIES = [
  'grocery',
  'restaurant',
  'fuel',
  'travel',
  'electronics',
  'digital_goods',
  'gift_cards',
] as const;

/** A fresh synthetic transaction id, so each submit is a new transaction unless "Send again" is used. */
export function newTransactionId(now = Date.now(), random = Math.random): string {
  return `ui-${now.toString(36)}-${Math.floor(random() * 36 ** 4)
    .toString(36)
    .padStart(4, '0')}`;
}

/** `yyyy-MM-ddTHH:mm` in UTC, the value format of the timestamp field. */
export function toUtcInput(date: Date): string {
  return date.toISOString().slice(0, 16);
}

/** The timestamp field's value (UTC, with or without seconds) as an ISO-8601 instant, or null when invalid. */
export function fromUtcInput(value: string): string | null {
  const date = new Date(value.length === 16 ? value + ':00Z' : value + 'Z');
  return Number.isNaN(date.getTime()) ? null : date.toISOString();
}

export interface Preset {
  id: string;
  label: string;
  hint: string;
  values: Partial<{
    amount: string;
    currency: string;
    merchantCategory: string;
    country: string;
    deviceId: string;
    /** Hour of day (UTC) for the timestamp; the current time when absent. */
    hourUtc: number;
  }>;
}

/** Synthetic scenarios that exercise the model, the hard rules and the velocity features. */
export const PRESETS: Preset[] = [
  {
    id: 'everyday',
    label: 'Everyday purchase',
    hint: 'small grocery payment, usual device and country',
    values: {
      amount: '42.50',
      currency: 'EUR',
      merchantCategory: 'grocery',
      country: 'DE',
      deviceId: 'dev-phone-01',
    },
  },
  {
    id: 'night-electronics',
    label: 'Night electronics, new device',
    hint: 'larger amount at 02:30 UTC on a device the account has not used; after an everyday purchase it lands in review',
    values: {
      amount: '899.00',
      currency: 'EUR',
      merchantCategory: 'electronics',
      country: 'DE',
      deviceId: 'dev-unknown-77',
      hourUtc: 2,
    },
  },
  {
    id: 'gift-cards-abroad',
    label: 'Gift cards abroad',
    hint: 'gift cards in another country on a new device',
    values: {
      amount: '450.00',
      currency: 'USD',
      merchantCategory: 'gift_cards',
      country: 'US',
      deviceId: 'dev-unknown-91',
    },
  },
  {
    id: 'blocked-country',
    label: 'Blocked country',
    hint: 'hard rule: country on the block list',
    values: {
      amount: '120.00',
      currency: 'EUR',
      merchantCategory: 'travel',
      country: 'KP',
      deviceId: 'dev-phone-01',
    },
  },
  {
    id: 'over-limit',
    label: 'Over the amount limit',
    hint: 'hard rule: amount above the maximum',
    values: {
      amount: '12500.00',
      currency: 'EUR',
      merchantCategory: 'travel',
      country: 'DE',
      deviceId: 'dev-phone-01',
    },
  },
];

/** The ids the service accepts (ScoreRequest): both are path segments of other endpoints. */
const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:-]*$/;
const ID_VALIDATORS = [
  Validators.required,
  Validators.maxLength(64),
  Validators.pattern(ID_PATTERN),
];

const AMOUNT_PATTERN = /^\d{1,12}(\.\d{1,2})?$/;

/**
 * Submits a synthetic transaction to POST /v1/transactions/score and explains the decision: score against the
 * thresholds, each reason, rule hits, fallback, latency and idempotent replay, then what the feature store now holds
 * for the account.
 */
@Component({
  selector: 'app-score-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    ReactiveFormsModule,
    MatButtonModule,
    MatFormFieldModule,
    MatInputModule,
    MatProgressBarModule,
    MatSelectModule,
    RouterLink,
    DecisionPill,
    Icon,
    PageHeader,
    Problem,
    ScoreBar,
  ],
  templateUrl: './score.html',
  styleUrl: './score.scss',
})
export class ScorePage {
  private readonly api = inject(FraudApi);
  protected readonly session = inject(Session);

  protected readonly model = this.api.modelResource();
  protected readonly presets = PRESETS;
  protected readonly categories = MERCHANT_CATEGORIES;
  protected readonly idError =
    'Up to 64 letters, digits and . _ : -, starting with a letter or digit';

  protected readonly form = new FormGroup({
    transactionId: new FormControl(newTransactionId(), {
      nonNullable: true,
      validators: ID_VALIDATORS,
    }),
    accountId: new FormControl('acct-demo-001', {
      nonNullable: true,
      validators: ID_VALIDATORS,
    }),
    amount: new FormControl('42.50', {
      nonNullable: true,
      validators: [Validators.required, Validators.pattern(AMOUNT_PATTERN), Validators.min(0.01)],
    }),
    currency: new FormControl('EUR', {
      nonNullable: true,
      validators: [Validators.required, Validators.pattern(/^[A-Za-z]{3}$/)],
    }),
    merchantCategory: new FormControl<string>('grocery', {
      nonNullable: true,
      validators: [Validators.required, Validators.maxLength(32)],
    }),
    country: new FormControl('DE', {
      nonNullable: true,
      validators: [Validators.required, Validators.pattern(/^[A-Za-z]{2}$/)],
    }),
    deviceId: new FormControl('dev-phone-01', {
      nonNullable: true,
      validators: [Validators.required, Validators.maxLength(128)],
    }),
    timestamp: new FormControl(toUtcInput(new Date()), {
      nonNullable: true,
      validators: [Validators.required],
    }),
  });

  protected readonly sending = signal(false);
  protected readonly problem = signal<ApiProblem | null>(null);
  protected readonly result = signal<ScoreResult | null>(null);
  protected readonly sent = signal<ScoreRequest | null>(null);
  protected readonly account = signal<AccountView | null>(null);
  protected readonly accountProblem = signal<ApiProblem | null>(null);

  protected readonly explained = computed(() =>
    (this.result()?.response.reasons ?? []).map(describeReason),
  );
  protected readonly ruleHits = computed(() =>
    this.explained().filter((r) => r.kind === 'rule' || r.kind === 'fallback'),
  );
  protected readonly modelReasons = computed(() =>
    this.explained().filter((r) => r.kind === 'model' || r.kind === 'system'),
  );

  protected readonly fmt = { formatInt, formatMoney, formatMs, formatTime };

  protected applyPreset(preset: Preset): void {
    const { hourUtc, ...values } = preset.values;
    const at = new Date();
    if (hourUtc != null) {
      at.setUTCHours(hourUtc, 30, 0, 0);
      if (at.getTime() > Date.now()) {
        // Before that hour the scenario is the night before: the service refuses a time in the future.
        at.setUTCDate(at.getUTCDate() - 1);
      }
    }
    this.form.patchValue({
      ...values,
      transactionId: newTransactionId(),
      timestamp: toUtcInput(at),
    });
  }

  protected newId(): void {
    this.form.controls.transactionId.setValue(newTransactionId());
  }

  protected submit(): void {
    const v = this.form.getRawValue();
    const timestamp = fromUtcInput(v.timestamp);
    if (this.form.invalid || !timestamp || this.sending()) {
      this.form.markAllAsTouched();
      return;
    }
    this.send({
      transactionId: v.transactionId.trim(),
      accountId: v.accountId.trim(),
      amount: Number(v.amount),
      currency: v.currency.trim().toUpperCase(),
      merchantCategory: v.merchantCategory,
      country: v.country.trim().toUpperCase(),
      deviceId: v.deviceId.trim(),
      timestamp,
    });
  }

  /** Sends the last request again with the same transaction id: the service answers from its idempotency store. */
  protected resend(): void {
    const last = this.sent();
    if (last && !this.sending()) {
      this.send(last);
    }
  }

  private send(request: ScoreRequest): void {
    this.sending.set(true);
    this.problem.set(null);
    this.api.score(request).subscribe({
      next: (result) => {
        this.sending.set(false);
        this.result.set(result);
        this.sent.set(request);
        this.loadAccount(request.accountId);
        if (!result.idempotentReplay) {
          this.newId();
        }
      },
      error: (error: unknown) => {
        this.sending.set(false);
        this.problem.set(toApiProblem(error));
      },
    });
  }

  /** Only an analyst sees what is kept about an account. */
  private loadAccount(accountId: string): void {
    if (!this.session.may('analyst')) {
      return;
    }
    this.accountProblem.set(null);
    this.api.accountFeatures(accountId).subscribe({
      next: (view) => this.account.set(view),
      error: (error: unknown) => {
        this.account.set(null);
        this.accountProblem.set(toApiProblem(error));
      },
    });
  }
}
