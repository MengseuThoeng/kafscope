# Security

## Reporting a problem

Please don't open a public issue for a security problem. Report it privately through [GitHub's vulnerability reporting](https://github.com/MengseuThoeng/kafscope/security/advisories/new). You'll get an answer within a week. Fixes are released as soon as they are ready, and you're credited unless you prefer not to be.

## What Kafscope protects, and what it doesn't

Kafscope has **no login yet**. Anyone who can reach it can read and change every cluster it knows, except read-only ones. So:

- It listens on `127.0.0.1` by default, and the examples publish it there only.
- To share it, put it behind a proxy that asks for a login, and add the host name to `KAFSCOPE_ALLOWED_HOSTS`.
- Mark clusters read-only where nobody should change anything. The server enforces this, not only the UI.

Inside those limits:

- **Other websites can't use it through your browser.**
  - The API refuses requests sent from other websites.
  - It answers only to `localhost`, IP addresses and the allowed host names, which blocks DNS rebinding.
- **Saved passwords and private keys are encrypted** with a key in the data folder, or in `KAFSCOPE_SECRET_KEY`. They are never sent back to the browser or written to logs.
- **A saved password is only reused** if the cluster's servers and security settings did not change. So an edited cluster can't send it somewhere else. The passwords of a Schema Registry and of Kafka Connect follow the same rule, and are never sent along with a redirect.
- **Secrets in connector settings are hidden** by the server. It goes by the name of the setting, and finds passwords in addresses, so a secret under an unusual name can still show.
- **Reading has limits.**
  - Every scan of a topic has a fixed limit.
  - Live views are limited in number and speed.
  - Browsing never joins a consumer group, so it can't change any group's offsets.

## Supported versions

Only the latest release gets fixes while Kafscope is below 1.0.
