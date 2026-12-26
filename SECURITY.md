# Security

## Reporting a problem

Please don't open a public issue for a security problem. Report it privately through [GitHub's vulnerability reporting](https://github.com/MengseuThoeng/kafscope/security/advisories/new). You'll get an answer within a week. Fixes are released as soon as they are ready, and you're credited unless you prefer not to be.

## What Kafscope protects, and what it doesn't

**Login is off until you set it up.** Until then, anyone who can reach Kafscope can read and change every cluster it knows, except read-only ones, and can also be the one who sets up login. So:

- It listens on `127.0.0.1` by default, and the examples publish it there only.
- Turn on login before you share it, and put it behind a proxy with HTTPS. Kafscope itself only speaks HTTP.
- Mark clusters read-only where nobody should change anything. The server enforces this, not only the UI.

With login on:

- **The server checks the role on every request.** A user can have another role on single clusters, or no access to them. A viewer of a cluster can read every message in it. Roles are about clusters in Kafscope: if two of them lead to the same Kafka or the same Kafka Connect, access to one is access to both.
- **Passwords are stored as Argon2id hashes.** Guessing gets slower after 5 wrong ones for the same user and address. Behind a proxy all requests have the proxy's address, so there someone could slow down the sign-in of others.
- **Sessions end** after 7 days without use, after 30 days, and when the password changes or the user is removed. Only a hash of the session is stored, and scripts on the page can't read the cookie.
- **Single sign-on** knows people by the ID of the provider, never by their name or email address, so nobody can take over an account by using its name. Groups are only read when someone signs in, and such a session lasts 12 hours at most. Until then, someone keeps the access that they lost at the provider. The client secret and the tokens are never logged or sent to the browser.
- **The audit log** can't be changed in Kafscope, but whoever has the data folder can. Collect the server's log output elsewhere if you need proof.

Always:

- **Other websites can't use it through your browser.**
  - The API refuses requests sent from other websites.
  - It answers only to `localhost`, IP addresses and the allowed host names, which blocks DNS rebinding.
- **Saved passwords and private keys are encrypted** with a key in the data folder, or in `KAFSCOPE_SECRET_KEY`. They are never sent back to the browser or written to logs.
- **A saved password is only reused** if the cluster's servers and security settings did not change. So an edited cluster can't send it somewhere else. The passwords of a Schema Registry and of Kafka Connect follow the same rule, and are never sent along with a redirect.
- **Secrets in connector settings are hidden** by the server. It goes by the name of the setting, and finds passwords in addresses, so a secret under an unusual name can still show.
- **Secrets of a connector stay with their server.** Someone who edits a connector can keep a hidden password without seeing it, but not after changing an address, driver or class. Kafscope recognizes these by name, so treat editors as people who may use your connectors' passwords. Whoever may create connectors can also read what the Kafka Connect workers can read, such as files.
- **The address of a webhook counts as a password.** It is encrypted, and only admins can set it. They only see its host name afterwards. Notifications contain the names of clusters and consumer groups.
- **Reading has limits.**
  - Every scan of a topic has a fixed limit.
  - Live views are limited in number and speed.
  - Browsing never joins a consumer group, so it can't change any group's offsets.

## Supported versions

Only the latest release gets fixes while Kafscope is below 1.0.
