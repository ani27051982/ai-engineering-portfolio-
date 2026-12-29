// Angular page showing the model, decision thresholds, rules, stores and demo
// model fault injection controls.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, inject, signal } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MatButtonToggleModule } from '@angular/material/button-toggle';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { ApiProblem, toApiProblem } from '../../core/api-error';
import { FaultMode } from '../../core/api.models';
import { FraudApi } from '../../core/fraud-api.service';
import { Session } from '../../core/session';
import { formatInt, formatMoney } from '../../shared/format';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';

export const FAULT_MODES: { mode: FaultMode; label: string; hint: string }[] = [
  { mode: 'NONE', label: 'Off', hint: 'the model scores normally' },
  {
    mode: 'ERROR',
    label: 'Model error',
    hint: 'every model call fails; the fallback rules decide',
  },
  {
    mode: 'SLOW',
    label: 'Model slow',
    hint: 'model calls exceed the timeout; the fallback rules decide',
  },
];

/**
 * What decides a transaction: the model (version, features, coefficients), the thresholds that turn a score into a
 * decision, the hard and fallback rules, the active stores and, in the demo profile, model fault injection.
 */
@Component({
  selector: 'app-model-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [MatButtonModule, MatButtonToggleModule, MatProgressBarModule, PageHeader, Problem],
  templateUrl: './model.html',
  styleUrl: './model.scss',
})
export class ModelPage {
  private readonly api = inject(FraudApi);
  private readonly session = inject(Session);

  protected readonly model = this.api.modelResource();
  protected readonly problem = computed(() => {
    const e = this.model.error();
    return e ? toApiProblem(e) : null;
  });
  /** The demo's switch, for an admin only. */
  protected readonly faultEnabled = computed(
    () => (this.model.value()?.faultInjectionEnabled ?? false) && this.session.may('admin'),
  );
  protected readonly fault = this.api.faultModeResource(this.faultEnabled);

  /** Features by absolute weight, with the bar width relative to the largest. */
  protected readonly features = computed(() => {
    const list = [...(this.model.value()?.features ?? [])].sort(
      (a, b) => Math.abs(b.coefficient) - Math.abs(a.coefficient),
    );
    const max = Math.max(...list.map((f) => Math.abs(f.coefficient)), 1e-9);
    return list.map((f) => ({ ...f, width: (Math.abs(f.coefficient) / max) * 100 }));
  });

  protected readonly faultModes = FAULT_MODES;
  protected readonly settingFault = signal(false);
  protected readonly faultProblem = signal<ApiProblem | null>(null);

  protected readonly fmt = { formatInt, formatMoney };

  protected setFault(mode: FaultMode): void {
    if (this.settingFault()) {
      return;
    }
    this.settingFault.set(true);
    this.faultProblem.set(null);
    this.api.setFaultMode(mode).subscribe({
      next: () => {
        this.settingFault.set(false);
        this.fault.reload();
      },
      error: (error: unknown) => {
        this.settingFault.set(false);
        this.faultProblem.set(toApiProblem(error));
      },
    });
  }
}
