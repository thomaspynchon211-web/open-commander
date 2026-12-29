# Operating assumptions

Open Commander handles small local text jobs for a single trusted owner. Every producer that can place a job in the inbox can read the entire sandbox through receipts and create files there.

* Keep the project and exchange on private local storage. Use fresh directories controlled by the same non-privileged account. Keep the parent directories, state, exchange and sandbox free of links and other writers. Do not share a transport between projects.
* An upstream application must authenticate callers and decide which jobs it authorizes. The worker has no authentication layer. Do not expose it to a network, a public sync folder, untrusted plugins or unreviewed model output.
* Path checks help catch mistakes. They do not isolate a malicious local process that can replace files or directories during a job. Do not execute files from a sandbox or use it as a directory from which programs load code or configuration.
* Requests, replies, processed files and SQLite can contain plaintext content. Keep secrets out. There is no retention job or hard quota on total disk use. Removing the journal removes the record needed to distinguish a retry from a new request.
* If a receipt reports an uncertain outcome, stop sending the job, check the affected path and journal, and reconcile the result manually. Never assume that a missing receipt proves a write failed.

For a security concern, use GitHub private vulnerability reporting if enabled. Otherwise open a minimal issue asking for a private contact. Leave personal data and sensitive details out of public reports.
