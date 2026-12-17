---
doc_id: aml-transaction-monitoring
title: AML Transaction Monitoring Procedure
version: 2.4
effective_date: 2025-06-15
owner: Money Laundering Reporting Officer
supersedes:
---

# AML Transaction Monitoring Procedure

Northwind Payments Ltd is a fictional payment institution. This document is synthetic and was written for a software demonstration.

## 1 Purpose

This procedure describes how Northwind Payments Ltd monitors payments for signs of money laundering and terrorist financing, how alerts are investigated and how suspicious activity is reported. It applies to card payments, account to account transfers and merchant settlements. The Money Laundering Reporting Officer owns the procedure and approves every change to the monitoring rules.

## 2 Monitoring rules

### 2.1 Automated scenarios

The monitoring system runs automated scenarios on every transaction within one hour of settlement. The scenarios cover rapid movement of funds, where money received is sent out again within 48 hours, structuring of cash deposits just below reporting limits, payments to or from high risk third countries, and sudden increases in volume compared with the customer's previous 90 days. Each scenario produces an alert with a score between 0 and 100.

### 2.2 Threshold tuning

Scenario thresholds are tuned every six months using a sample of closed alerts. A change to a threshold must be tested on at least three months of historical data and approved by the Money Laundering Reporting Officer before it goes live. The tuning report records the expected change in alert volume and the number of true positive cases that would have been missed.

## 3 Alert handling

### 3.1 First line review

An analyst in the transaction monitoring team reviews each alert. Alerts with a score of 80 or above must be reviewed within one business day, and all other alerts within five business days. The analyst either closes the alert with a written rationale or escalates it to an investigation. Closing an alert without a rationale is not permitted.

### 3.2 Investigations

An investigation gathers the customer's transaction history, the know your customer file and any open source information. Investigations must be completed within 20 business days of escalation. If the investigator finds grounds to suspect money laundering, the case is passed to the Money Laundering Reporting Officer with a recommendation.

## 4 Suspicious activity reporting

The Money Laundering Reporting Officer decides whether to submit a suspicious activity report to the national Financial Intelligence Unit. The decision is recorded with its reasons whether or not a report is made. When a report is submitted, the firm does not process further transactions on the account that require consent until consent is received or the statutory notice period has passed. Tipping off the customer is a criminal offence and staff must never disclose that a report exists.

## 5 Sanctions screening

All payments are screened against the consolidated sanctions lists before they are released. A potential match stops the payment and creates a sanctions alert, which must be resolved within four hours during business hours. Confirmed matches are frozen and reported to the national sanctions authority on the same day.

## 6 Management information

The Money Laundering Reporting Officer reports monthly to the Risk Committee on alert volumes, the age of open alerts, investigations completed and reports filed. The annual report of the Money Laundering Reporting Officer is presented to the Board within three months of the year end.
