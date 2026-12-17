// Admin page showing pipeline counters and the audit trail, and issuing API
// keys for a tenant.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, inject, signal } from '@angular/core';
import { FormControl, FormGroup, ReactiveFormsModule, Validators } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { RouterLink } from '@angular/router';
import { ApiProblem, toApiProblem } from '../../core/api-error';
import { IssuedKey } from '../../core/api.models';
import { CredentialsStore } from '../../core/credentials.store';
import { GatewayApi } from '../../core/gateway-api.service';
import { formatTime } from '../../shared/format';
import { Icon } from '../../shared/icon';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';

/** One counter of the pipeline status, flattened from its nested JSON for display. */
export interface PipelineCounter {
  section: string;
  name: string;
  value: string;
}

/** Flattens {kafka: {publisher: {sent: 3}}} into [{section: 'kafka', name: 'publisher.sent', value: '3'}]. */
export function flattenPipeline(status: Record<string, unknown>): PipelineCounter[] {
  const out: PipelineCounter[] = [];
  const walk = (section: string, prefix: string, value: unknown): void => {
    if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
      for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
        walk(section, prefix ? `${prefix}.${k}` : k, v);
      }
    } else {
      out.push({
        section,
        name: prefix || section,
        value: Array.isArray(value) ? value.join(', ') : String(value),
      });
    }
  };
  for (const [section, value] of Object.entries(status)) {
    if (section !== 'profiles') {
      walk(section, '', value);
    }
  }
  return out;
}

/** Operator views behind the admin key: usage pipeline, audit trail, API key issue. */
@Component({
  selector: 'app-admin-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    ReactiveFormsModule,
    MatButtonModule,
    MatFormFieldModule,
    MatInputModule,
    MatProgressBarModule,
    RouterLink,
    Icon,
    PageHeader,
    Problem,
  ],
  templateUrl: './admin.html',
  styleUrl: './admin.scss',
})
export class AdminPage {
  private readonly api = inject(GatewayApi);
  protected readonly credentials = inject(CredentialsStore);

  protected readonly pipeline = this.api.pipelineResource();
  protected readonly auditTenant = signal('');
  protected readonly auditLimit = signal(50);
  protected readonly audit = this.api.auditResource(this.auditTenant, this.auditLimit);

  protected readonly profiles = computed(() => {
    const p = this.pipeline.value()?.['profiles'];
    return Array.isArray(p) ? (p as string[]) : [];
  });
  protected readonly counters = computed(() => {
    const value = this.pipeline.value();
    return value ? flattenPipeline(value) : [];
  });
  protected readonly pipelineProblem = computed(() => {
    const e = this.pipeline.error();
    return e ? toApiProblem(e) : null;
  });
  protected readonly auditProblem = computed(() => {
    const e = this.audit.error();
    return e ? toApiProblem(e) : null;
  });

  protected readonly issueForm = new FormGroup({
    tenantId: new FormControl('', { nonNullable: true, validators: [Validators.required] }),
    label: new FormControl('console', { nonNullable: true }),
  });
  protected readonly issuing = signal(false);
  protected readonly issued = signal<IssuedKey | null>(null);
  protected readonly issueProblem = signal<ApiProblem | null>(null);
  protected readonly copied = signal(false);

  protected readonly formatTime = formatTime;

  protected setAuditTenant(value: string): void {
    this.auditTenant.set(value.trim());
  }

  protected issue(): void {
    if (this.issueForm.invalid || this.issuing()) {
      this.issueForm.markAllAsTouched();
      return;
    }
    const { tenantId, label } = this.issueForm.getRawValue();
    this.issuing.set(true);
    this.issued.set(null);
    this.issueProblem.set(null);
    this.copied.set(false);
    this.api.issueApiKey(tenantId.trim(), label.trim()).subscribe({
      next: (key) => {
        this.issuing.set(false);
        this.issued.set(key);
      },
      error: (error: unknown) => {
        this.issuing.set(false);
        this.issueProblem.set(toApiProblem(error));
      },
    });
  }

  protected async copyKey(): Promise<void> {
    const key = this.issued()?.apiKey;
    if (key && navigator.clipboard) {
      await navigator.clipboard.writeText(key);
      this.copied.set(true);
    }
  }
}
