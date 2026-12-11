# AppDynamics alerts in this POC (mock controller)
## Business Transaction response time is much higher than normal
Baseline health rule on the average response time (ms) of a tier. Warning when the evaluation-window average
is more than 2 standard deviations above the baseline, critical above 3 standard deviations.
Typical effect: order requests become slow, users see timeouts, IO orders can stay PENDING longer.
First checks: slow downstream calls (database, ServiceNow API, vRA, AAP Controller), thread pool saturation,
recent deployments or configuration changes on the tier.
## Business Transaction error rate is much higher than normal
Baseline health rule on the error rate (%) of a tier. Warning above 2 standard deviations, critical above 3.
Typical effect: order submissions fail more often; failed IO orders and new incidents usually follow.
First checks: application error logs in Splunk for the same time window, failing dependency, recent changes.
## JVM Heap utilization is too high
Static health rule: warning above 85 percent heap used, critical above 95 percent.
If heap keeps growing the JVM can run out of memory and restart (APP_SERVER_RESTART event follows).
First checks: memory leak or very large requests, garbage collection activity, heap size settings.
## APP_SERVER_RESTART
The application server JVM on a node was restarted (for example after running out of memory).
In-flight orders on that node can fail or stay PENDING. Check what happened just before the restart.
## AGENT_METRIC_REG_LIMIT_REACHED
The AppDynamics agent reached its metric registration limit (1800 in this POC). New metrics are no longer
reported until the limit is raised or unused metrics are cleaned up, so monitoring of that node is incomplete.