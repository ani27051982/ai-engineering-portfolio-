// Author: Animesh Kumar Dubey

/**
 * Synthetic data for "Tidewell Freight", a fictional parcel carrier. Nothing here describes a real
 * company or system. Values are fixed or derived from a seeded generator so outputs are reproducible.
 */

export const SERVICES = ['shipment-api', 'route-planner', 'label-service', 'tracking-web', 'billing-worker'] as const;
export type ServiceName = (typeof SERVICES)[number];

/** All synthetic time series and statuses are anchored here, not to the wall clock. */
export const DATA_ANCHOR = new Date('2026-12-01T12:00:00Z');

export interface ServiceStatus {
  service: ServiceName;
  status: 'operational' | 'degraded' | 'outage';
  owner_team: string;
  version: string;
  last_deploy: string;
  open_incidents: string[];
  dependencies: ServiceName[];
}

export const SERVICE_STATUS: Record<ServiceName, ServiceStatus> = {
  'shipment-api': {
    service: 'shipment-api',
    status: 'operational',
    owner_team: 'shipping-core',
    version: '4.18.2',
    last_deploy: '2026-11-30T16:05:00Z',
    open_incidents: [],
    dependencies: ['route-planner', 'label-service'],
  },
  'route-planner': {
    service: 'route-planner',
    status: 'operational',
    owner_team: 'routing',
    version: '2.8.4',
    last_deploy: '2026-12-01T11:31:00Z',
    open_incidents: [],
    dependencies: [],
  },
  'label-service': {
    service: 'label-service',
    status: 'operational',
    owner_team: 'shipping-core',
    version: '1.33.7',
    last_deploy: '2026-11-27T09:40:00Z',
    open_incidents: [],
    dependencies: [],
  },
  'tracking-web': {
    service: 'tracking-web',
    status: 'operational',
    owner_team: 'customer-web',
    version: '7.2.1',
    last_deploy: '2026-11-29T14:12:00Z',
    open_incidents: [],
    dependencies: ['shipment-api'],
  },
  'billing-worker': {
    service: 'billing-worker',
    status: 'degraded',
    owner_team: 'payments-platform',
    version: '3.4.5',
    last_deploy: '2026-11-25T08:30:00Z',
    open_incidents: ['INC-2042'],
    dependencies: [],
  },
};

export interface Runbook {
  id: string;
  title: string;
  services: ServiceName[];
  tags: string[];
  summary: string;
  steps: string[];
}

export const RUNBOOKS: Runbook[] = [
  {
    id: 'rb-high-latency',
    title: 'High API latency',
    services: ['shipment-api', 'route-planner'],
    tags: ['latency', 'p95', 'slow', 'timeout'],
    summary: 'p95 latency above the SLO for more than 10 minutes.',
    steps: [
      'Check whether a deploy or config change landed in the last hour.',
      'Compare p95 latency and CPU on the dashboard for the affected service.',
      'If a recent deploy correlates, roll back (see rb-deploy-rollback).',
      'If CPU is saturated, scale out by two replicas and watch for 10 minutes.',
    ],
  },
  {
    id: 'rb-deploy-rollback',
    title: 'Rolling back a bad deploy',
    services: ['shipment-api', 'route-planner', 'label-service', 'tracking-web', 'billing-worker'],
    tags: ['deploy', 'rollback', 'release', 'regression'],
    summary: 'Return a service to its previous release when a deploy causes errors or latency.',
    steps: [
      'Announce the rollback in the incident channel.',
      'Run the pipeline rollback job for the previous tagged release.',
      'Confirm error rate and p95 latency return to baseline within 15 minutes.',
      'Open a follow-up ticket for the faulty change.',
    ],
  },
  {
    id: 'rb-queue-backlog',
    title: 'Queue backlog growing',
    services: ['billing-worker'],
    tags: ['queue', 'backlog', 'consumer', 'lag'],
    summary: 'Consumer lag rises steadily and is not draining.',
    steps: [
      'Check consumer error logs for poison messages.',
      'Move poison messages to the dead letter queue.',
      'Scale consumers if lag keeps rising with no errors.',
    ],
  },
  {
    id: 'rb-db-connections',
    title: 'Database connection pool exhausted',
    services: ['shipment-api', 'billing-worker'],
    tags: ['database', 'connections', 'pool', 'timeout'],
    summary: 'Requests fail with pool timeout errors.',
    steps: [
      'Check active connections per replica against the pool size.',
      'Look for long running queries and cancel them if safe.',
      'Restart one replica at a time if connections leak.',
    ],
  },
  {
    id: 'rb-cert-expiry',
    title: 'TLS certificate expiry',
    services: ['tracking-web', 'shipment-api'],
    tags: ['tls', 'certificate', 'expiry', 'https'],
    summary: 'A certificate expires within 14 days.',
    steps: [
      'Confirm the expiry date with the certificate inventory.',
      'Trigger renewal through the certificate manager.',
      'Verify the new certificate is served on every endpoint.',
    ],
  },
  {
    id: 'rb-disk-pressure',
    title: 'Disk pressure on worker nodes',
    services: ['billing-worker', 'label-service'],
    tags: ['disk', 'storage', 'node', 'eviction'],
    summary: 'Node disk usage above 85 percent, pods at risk of eviction.',
    steps: [
      'Identify the largest directories on the node.',
      'Rotate or ship local logs.',
      'Cordon the node if usage keeps rising.',
    ],
  },
];

export interface IncidentEvent {
  at: string;
  kind: 'deploy' | 'config_change' | 'alert' | 'action' | 'note' | 'resolve';
  actor: string;
  text: string;
}

export interface Incident {
  id: string;
  service: ServiceName;
  severity: 'sev1' | 'sev2' | 'sev3' | 'sev4';
  title: string;
  status: 'open' | 'resolved';
  events: IncidentEvent[];
}

export const INCIDENTS: Incident[] = [
  {
    id: 'INC-2041',
    service: 'route-planner',
    severity: 'sev2',
    title: 'Route planning requests slow after release 2.9.0',
    status: 'resolved',
    events: [
      { at: '2026-12-01T11:02:00Z', kind: 'deploy', actor: 'pipeline', text: 'route-planner 2.9.0 deployed (new road graph cache)' },
      { at: '2026-12-01T11:16:00Z', kind: 'alert', actor: 'monitoring', text: 'route-planner p95 latency 2400 ms, SLO is 800 ms' },
      { at: '2026-12-01T11:19:00Z', kind: 'note', actor: 'on-call', text: 'Shipment API retries rising; customers see slow quotes' },
      { at: '2026-12-01T11:24:00Z', kind: 'action', actor: 'on-call', text: 'Scaled route-planner from 6 to 8 replicas, no improvement' },
      { at: '2026-12-01T11:31:00Z', kind: 'action', actor: 'on-call', text: 'Rolled back route-planner to 2.8.4' },
      { at: '2026-12-01T11:44:00Z', kind: 'resolve', actor: 'on-call', text: 'p95 latency back to 310 ms, incident resolved' },
    ],
  },
  {
    id: 'INC-2042',
    service: 'billing-worker',
    severity: 'sev3',
    title: 'Invoice queue backlog',
    status: 'open',
    events: [
      { at: '2026-12-01T09:50:00Z', kind: 'config_change', actor: 'payments-platform', text: 'Invoice batch size raised from 200 to 1000' },
      { at: '2026-12-01T10:20:00Z', kind: 'alert', actor: 'monitoring', text: 'billing-worker consumer lag above 50,000 messages' },
      { at: '2026-12-01T10:35:00Z', kind: 'action', actor: 'on-call', text: 'Scaled consumers from 4 to 6, lag still rising slowly' },
      { at: '2026-12-01T10:52:00Z', kind: 'note', actor: 'on-call', text: 'Consumer logs show batch timeouts against the tax service' },
    ],
  },
];
