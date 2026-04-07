# WhatsApp Notifier (OpenClaw Gateway)

Ce projet a été créé pour **envoyer des messages WhatsApp via la gateway OpenClaw** sans exposer directement la logique métier à l’extérieur.

Il consomme un flux SSE (ntfy) puis relaie les messages vers WhatsApp via l’API HTTP de la gateway OpenClaw (`/tools/invoke`).

## Pourquoi ce projet

- Centraliser l’envoi WhatsApp via OpenClaw.
- Utiliser ntfy/pub-sub comme source d’événements en entrée, tout en gardant la sortie WhatsApp derrière la gateway.
- Permettre aussi la planification d’envois avec le scheduler OpenClaw (cron) côté gateway.

## Variables d’environnement

Le projet utilise un fichier `.env` local (non commité).

Variables principales:

- `SSE_URL` (**obligatoire**)
- `OPENCLAW_BASE_URL` (par défaut: `http://127.0.0.1:18789`)
- `OPENCLAW_CHANNEL` (par défaut: `whatsapp`)
- `OPENCLAW_ACCOUNT` (optionnel)
- `OPENCLAW_API_TOKEN` (optionnel, requis si la gateway est en auth token/password)
- `WA_TARGET_NUMBER` (optionnel, fallback destinataire)

Exemple minimal:

```env
SSE_URL=https://ntfy.mongulu.cm/wa/sse
OPENCLAW_BASE_URL=http://127.0.0.1:18789
OPENCLAW_CHANNEL=whatsapp
OPENCLAW_API_TOKEN=...
WA_TARGET_NUMBER=+33609773221
```

## Lancer le service

```bash
npm install
npm start
```

## Planifier un envoi sans gérer de token applicatif

Pour planifier des envois, le plus simple est d’utiliser le scheduler intégré OpenClaw:

```bash
openclaw cron add \
  --name "Rappel WhatsApp" \
  --at "2026-04-08T08:00:00Z" \
  --session isolated \
  --message "Envoie le message WhatsApp prévu à +33609773221"
```

Puis:

```bash
openclaw cron list
openclaw cron runs --id <job-id>
```

L’intérêt ici est d’éviter de créer/maintenir des tokens applicatifs tiers pour la planification: tout passe par la gateway OpenClaw et son cron natif.

## API d’envoi direct (gateway)

Le projet appelle:

- `POST /tools/invoke`

Si la gateway est en `gateway.auth.mode="token"`, il faut envoyer:

- `Authorization: Bearer <gateway.auth.token>`

## Sources (docs officielles)

- OpenClaw CLI cron: https://docs.openclaw.ai/cli/cron
- OpenClaw Cron jobs: https://docs.openclaw.ai/cron/
- OpenClaw Scheduled Tasks: https://docs.openclaw.ai/automation/cron-jobs
- OpenClaw Tools Invoke HTTP API: https://docs.openclaw.ai/gateway/tools-invoke-http-api
- OpenClaw WhatsApp channel: https://docs.openclaw.ai/channels/whatsapp

