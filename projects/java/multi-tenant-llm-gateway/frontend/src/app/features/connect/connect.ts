// Connect page that checks a tenant or admin key against the gateway and stores
// it.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, inject, input, signal } from '@angular/core';
import { FormControl, ReactiveFormsModule, Validators } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatProgressSpinnerModule } from '@angular/material/progress-spinner';
import { Router } from '@angular/router';
import { ApiProblem, toApiProblem } from '../../core/api-error';
import { CredentialsStore } from '../../core/credentials.store';
import { GatewayApi } from '../../core/gateway-api.service';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';

/**
 * Entry of the tenant API key and the optional admin key. Each key is checked against the gateway before it is kept,
 * and both live in sessionStorage for this tab only.
 */
@Component({
  selector: 'app-connect-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    ReactiveFormsModule,
    MatFormFieldModule,
    MatInputModule,
    MatButtonModule,
    MatProgressSpinnerModule,
    PageHeader,
    Problem,
  ],
  templateUrl: './connect.html',
  styleUrl: './connect.scss',
})
export class ConnectPage {
  private readonly api = inject(GatewayApi);
  private readonly router = inject(Router);
  protected readonly credentials = inject(CredentialsStore);

  /** Where to go after connecting (set by the route guard). */
  readonly next = input<string | undefined>();

  protected readonly apiKey = new FormControl('', {
    nonNullable: true,
    validators: [Validators.required],
  });
  protected readonly adminKey = new FormControl('', {
    nonNullable: true,
    validators: [Validators.required],
  });

  protected readonly checkingApiKey = signal(false);
  protected readonly apiKeyProblem = signal<ApiProblem | null>(null);
  protected readonly connectedTenant = signal<string | null>(null);

  protected readonly checkingAdminKey = signal(false);
  protected readonly adminKeyProblem = signal<ApiProblem | null>(null);
  protected readonly adminConnected = signal(false);

  protected connect(): void {
    if (this.apiKey.invalid || this.checkingApiKey()) {
      this.apiKey.markAsTouched();
      return;
    }
    const key = this.apiKey.value.trim();
    this.checkingApiKey.set(true);
    this.apiKeyProblem.set(null);
    this.api.verifyApiKey(key).subscribe({
      next: (profile) => {
        this.checkingApiKey.set(false);
        this.credentials.setApiKey(key);
        this.connectedTenant.set(profile.tenantId);
        this.apiKey.reset();
        const target = this.next();
        void this.router.navigateByUrl(target && target.startsWith('/') ? target : '/overview');
      },
      error: (error: unknown) => {
        this.checkingApiKey.set(false);
        this.apiKeyProblem.set(toApiProblem(error));
      },
    });
  }

  protected connectAdmin(): void {
    if (this.adminKey.invalid || this.checkingAdminKey()) {
      this.adminKey.markAsTouched();
      return;
    }
    const key = this.adminKey.value.trim();
    this.checkingAdminKey.set(true);
    this.adminKeyProblem.set(null);
    this.api.verifyAdminKey(key).subscribe({
      next: () => {
        this.checkingAdminKey.set(false);
        this.credentials.setAdminKey(key);
        this.adminConnected.set(true);
        this.adminKey.reset();
      },
      error: (error: unknown) => {
        this.checkingAdminKey.set(false);
        this.adminKeyProblem.set(toApiProblem(error));
      },
    });
  }

  protected forgetAdmin(): void {
    this.credentials.setAdminKey('');
    this.adminConnected.set(false);
  }
}
