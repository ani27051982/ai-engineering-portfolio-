// Documents page that lists and ingests tenant documents and runs a RAG
// retrieval check.
//
// Author: Animesh Kumar Dubey

import { ChangeDetectionStrategy, Component, computed, inject, signal } from '@angular/core';
import { FormControl, FormGroup, ReactiveFormsModule, Validators } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatInputModule } from '@angular/material/input';
import { MatProgressBarModule } from '@angular/material/progress-bar';
import { ApiProblem, toApiProblem } from '../../core/api-error';
import { ChatResponse, DocumentIngestResponse } from '../../core/api.models';
import { GatewayApi } from '../../core/gateway-api.service';
import { formatInt, formatTime, isStandIn } from '../../shared/format';
import { Icon } from '../../shared/icon';
import { PageHeader } from '../../shared/page-header';
import { Problem } from '../../shared/problem';

/** Largest text the gateway accepts per document (DocumentIngestRequest: 200,000 characters). */
export const MAX_DOCUMENT_CHARS = 200_000;
/** Stricter than the gateway, which takes any id: ids made here stay easy to type, link and search. */
const DOCUMENT_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$/;

/**
 * The tenant's RAG collection: its documents, ingest of a new one, and a retrieval check that asks a question with
 * RAG on and shows which chunks were retrieved.
 */
@Component({
  selector: 'app-documents-page',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    ReactiveFormsModule,
    MatButtonModule,
    MatFormFieldModule,
    MatInputModule,
    MatProgressBarModule,
    Icon,
    PageHeader,
    Problem,
  ],
  templateUrl: './documents.html',
  styleUrl: './documents.scss',
})
export class DocumentsPage {
  private readonly api = inject(GatewayApi);

  protected readonly tenant = this.api.tenantResource();
  private readonly tenantId = computed(() => this.tenant.value()?.tenantId);
  protected readonly documents = this.api.documentsResource(this.tenantId);

  protected readonly listProblem = computed(() => {
    const error = this.tenant.error() ?? this.documents.error();
    return error ? toApiProblem(error) : null;
  });
  protected readonly totalChunks = computed(() =>
    (this.documents.value() ?? []).reduce((sum, d) => sum + d.chunks, 0),
  );

  protected readonly maxChars = MAX_DOCUMENT_CHARS;
  protected readonly ingestForm = new FormGroup({
    documentId: new FormControl('', {
      nonNullable: true,
      validators: [Validators.required, Validators.pattern(DOCUMENT_ID_PATTERN)],
    }),
    text: new FormControl('', {
      nonNullable: true,
      validators: [Validators.required, Validators.maxLength(MAX_DOCUMENT_CHARS)],
    }),
  });
  protected readonly ingesting = signal(false);
  protected readonly ingestProblem = signal<ApiProblem | null>(null);
  protected readonly ingested = signal<DocumentIngestResponse | null>(null);
  protected readonly fileNote = signal<string | null>(null);

  protected readonly query = new FormControl('', {
    nonNullable: true,
    validators: [Validators.required],
  });
  protected readonly retrieving = signal(false);
  protected readonly retrieveProblem = signal<ApiProblem | null>(null);
  protected readonly retrieval = signal<ChatResponse | null>(null);

  protected readonly fmt = { formatInt, formatTime, isStandIn };

  /** Refresh and Retry: the list needs the tenant id, so a failed tenant call has to be repeated too. */
  protected reload(): void {
    this.tenant.reload();
    this.documents.reload();
  }

  /** Reads a local text file into the form; nothing is uploaded until "Ingest" is pressed. */
  protected async loadFile(event: Event): Promise<void> {
    const file = (event.target as HTMLInputElement).files?.[0];
    if (!file) {
      return;
    }
    const text = await file.text();
    this.ingestForm.patchValue({
      text: text.slice(0, MAX_DOCUMENT_CHARS),
      documentId:
        this.ingestForm.controls.documentId.value ||
        file.name
          .replace(/\.[^.]+$/, '')
          .replace(/[^A-Za-z0-9._:-]/g, '-')
          .slice(0, 200),
    });
    this.fileNote.set(
      text.length > MAX_DOCUMENT_CHARS
        ? `${file.name}: truncated to ${formatInt(MAX_DOCUMENT_CHARS)} characters`
        : `${file.name}: ${formatInt(text.length)} characters`,
    );
  }

  protected ingest(): void {
    const id = this.tenantId();
    if (this.ingestForm.invalid || !id || this.ingesting()) {
      this.ingestForm.markAllAsTouched();
      return;
    }
    const { documentId, text } = this.ingestForm.getRawValue();
    this.ingesting.set(true);
    this.ingestProblem.set(null);
    this.ingested.set(null);
    this.api.ingestDocument(id, documentId.trim(), text).subscribe({
      next: (result) => {
        this.ingesting.set(false);
        this.ingested.set(result);
        this.ingestForm.reset();
        this.fileNote.set(null);
        this.documents.reload();
      },
      error: (error: unknown) => {
        this.ingesting.set(false);
        this.ingestProblem.set(toApiProblem(error));
      },
    });
  }

  /**
   * Retrieval goes through POST /v1/chat with useRag, the same path an application uses, so the result shows exactly
   * what the gateway would ground an answer in. It counts as one request against the rate limit and budget.
   */
  protected retrieve(): void {
    const models = this.tenant.value()?.allowedModels ?? [];
    if (this.query.invalid || !models.length || this.retrieving()) {
      this.query.markAsTouched();
      return;
    }
    const model = models.includes('fast') ? 'fast' : models[0];
    this.retrieving.set(true);
    this.retrieveProblem.set(null);
    this.api
      .chat({ model, useRag: true, messages: [{ role: 'user', content: this.query.value.trim() }] })
      .subscribe({
        next: (response) => {
          this.retrieving.set(false);
          this.retrieval.set(response);
        },
        error: (error: unknown) => {
          this.retrieving.set(false);
          this.retrieveProblem.set(toApiProblem(error));
        },
      });
  }
}
