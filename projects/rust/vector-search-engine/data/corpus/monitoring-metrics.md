# Monitoring and metrics

Larkspur collects metrics from every service without setup. Instance metrics include CPU, memory, disk and network use.

## Resolution and retention

Metrics are collected every 60 seconds. Data at one minute resolution is kept for 15 days, five minute averages for 63 days, and hourly averages for 15 months.

## Custom metrics

Applications can publish custom metrics through the API or with the Prometheus remote write protocol.
