---
title: "Réauthentifier Google Workspace sous Windows"
sidebar_label: "Google Workspace OAuth (Windows)"
description: "Renouveler en sécurité un jeton Google Workspace révoqué depuis PowerShell."
---

# Réauthentifier Google Workspace sous Windows

Cette procédure renouvelle `google_token.json` en conservant le client OAuth existant. Les étapes d'autorisation et de vérification ne traitent aucun message Gmail. Une éventuelle relance d'un cron Gmail est une action distincte qui peut lire ou modifier de vrais messages.

## Procédure recommandée

Ouvrez un PowerShell normal, sans droits administrateur, depuis la racine du dépôt `hermes-agent` :

```powershell
.\scripts\google_workspace_reauth.ps1 `
  -HermesHome "$env:LOCALAPPDATA\hermes"
```

Le script :

1. recherche Python, le CLI Hermes et le script officiel `setup.py` ;
2. vérifie la présence de `google_client_secret.json` sans afficher son contenu ;
3. affiche l'état du jeton actuel ;
4. génère le lien OAuth et ouvre le navigateur ;
5. demande l'URL complète de retour directement dans PowerShell ;
6. échange le code, puis exécute `--check` et `--check-live`.

Après le consentement Google, le navigateur est normalement redirigé vers une URL commençant par `http://localhost:1/`. L'erreur de connexion affichée par le navigateur est attendue : copiez l'URL complète dans le PowerShell qui exécute le script.

:::warning URL OAuth privée
L'URL de retour contient un code temporaire à usage unique. Ne la collez jamais dans une discussion, un ticket, un journal ou un document. Le script la demande avec `Read-Host`, afin qu'elle ne soit pas enregistrée dans l'historique des commandes PowerShell.
:::

Pour vérifier uniquement les chemins et l'état actuel, sans commencer OAuth :

```powershell
.\scripts\google_workspace_reauth.ps1 `
  -HermesHome "$env:LOCALAPPDATA\hermes" `
  -PreflightOnly
```

Si l'ouverture automatique du navigateur n'est pas disponible, ajoutez `-NoBrowser` et ouvrez manuellement l'URL affichée.

## Relancer un cron Gmail

Passez son identifiant avec `-CronJobId` si vous souhaitez que le script propose cette opération après une authentification réussie :

```powershell
.\scripts\google_workspace_reauth.ps1 `
  -HermesHome "$env:LOCALAPPDATA\hermes" `
  -CronJobId "IDENTIFIANT_DU_JOB"
```

Le script demande une confirmation explicite avant `hermes cron run`. Cette commande programme le job pour le prochain cycle du planificateur. Elle ne l'exécute pas immédiatement.

Évitez d'automatiser `hermes cron tick` dans cette procédure : un cycle manuel peut également lancer d'autres jobs arrivés à échéance. Si le gateway fonctionne, le planificateur prendra normalement le job au prochain cycle. Contrôlez ensuite l'historique :

```powershell
& .\venv\Scripts\hermes.exe cron runs IDENTIFIANT_DU_JOB --limit 5
```

## Résultats attendus

- Avant renouvellement : `TOKEN_REVOKED`, `REFRESH_FAILED` ou `invalid_grant`.
- Après échange : `OK: Authenticated`.
- Vérification locale : `AUTHENTICATED`.
- Vérification réelle : `LIVE_CHECK_OK`.

`--check-live` effectue une lecture réelle via Google Calendar. Il ne lit et ne modifie aucun message Gmail.

## Incidents courants

| Message | Action |
| --- | --- |
| `No client secret stored` | Téléchargez un client OAuth Google de type **Application de bureau**, puis enregistrez-le avec `setup.py --client-secret CHEMIN`. |
| `Error 403: access_denied` | Ajoutez le compte Google aux utilisateurs test de l'écran de consentement, ou faites autoriser le client par l'administrateur Workspace. |
| `redirect_uri_mismatch` | Recréez le client OAuth en choisissant **Application de bureau**, pas Application Web. |
| `OAuth state mismatch` | Recommencez avec le tout dernier lien produit par `--auth-url`. |
| Code expiré ou déjà utilisé | Relancez le script pour créer une nouvelle session OAuth. |
| `AUTHENTICATED (partial)` | Réautorisez et acceptez toutes les permissions nécessaires aux services utilisés. |
