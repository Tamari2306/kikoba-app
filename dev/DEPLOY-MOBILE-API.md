# Deploying branch `mobile-api` (Stage 2)

Status: built and tested against loopay-dev (76 backend tests + every web page checked).
**Nothing has been run on the live database or deployed.** Do these in order when you are ready.

## Why deploy soon: a live security hole is fixed here
Today the live web login accepts login tokens **without checking their signature**
(`auth.py` falls back to "decode anyway"; your project signs with ECC, which the old code never
verified). Anyone who knows a leader's email could forge a token and get their session.
This branch verifies every token properly.

## 1. Render environment variables (Dashboard → kikoba service → Environment)
| Variable | Value | Needed? |
|---|---|---|
| `SUPABASE_URL` | `https://aefnrdcgbxtrllverqpe.supabase.co` | **Required** (already set: the login page uses it). Login tokens are now checked against its public keys. |
| `SECRET_KEY` | a long random string | **Required**. If it is missing the app falls back to `dev-key-123` and web cookies can be forged. Check it exists. |
| `OWNER_TOKEN` | your existing owner token | **Required**. Owner pages now refuse everyone when it is missing (before: open to anyone). |
| `LOOPAY_TOKEN_SECRET` | a long random string (at least 32 characters; never reuse SECRET_KEY) | **Required for the app.** Signs app logins for members who sign in with phone + password. Changing it signs everyone out of the app. |
| `SUPABASE_JWT_SECRET` | – | Not needed (your project uses ECC keys). Leave as is. |
| `APP_MIN_VERSION` | `1.0.0` | Optional. Oldest app version allowed (force update). |
| `APP_LATEST_VERSION` | `1.0.0` | Optional. Newest version (soft "please update"). |
| `APP_STORE_URL_ANDROID`, `APP_STORE_URL_IOS` | store links | Optional, after the app is published. |
| `APP_MAINTENANCE` / `APP_MESSAGE` | `0` / text | Optional. |
| `EXPO_ACCESS_TOKEN` | from expo.dev | Optional. Only if you enable "enhanced push security" in Expo. |
| `SUBSCRIPTION_MIN_TZS` | `30000` | Optional (default 30000). Minimum monthly price per group. |
| `SUBSCRIPTION_PER_MEMBER_TZS` | `1000` | Optional (default 1000). Price per active member per month, used when it is above the minimum. |
| `PREMIUM_PRICE_TZS` | e.g. `15000` | Optional. Shown in the app's subscription screen; leave empty until you decide. |
| `SUBSCRIPTION_PAY_INSTRUCTIONS` | e.g. `Lipa kwa M-Pesa namba 07xx xxx xxx (jina ...), kisha tuma ujumbe wenye jina la kikundi.` | Optional. Shown to groups under "Jinsi ya kulipa". |

## 2. SQL on the live database (Supabase → kikoba-app → SQL Editor), BEFORE deploying
All three are purely additive (new columns / new tables; no data changes). Run each file's contents:
1. `dev/sql/001_expenses_void_columns.sql`: fixes the Expenses page/API, which crashes on live today.
2. `dev/sql/002_mobile_tables.sql`: `idempotency_keys` and `device_tokens` (phones of email accounts and of phone+password logins).
3. `dev/sql/003_balance_check_statements.sql`: M-Koba statements attached to Money Checks.

## 3. Supabase Auth setting to confirm (kikoba-app → Authentication → Sign In / Providers → Email)
**"Confirm email" must be ON.** Logins are linked to members by verified email/phone the first
time someone signs in; with confirmation off, someone could sign up with a leader's email.

## 4. Deploy
Merge `mobile-api` into `main` and let Render deploy (or deploy the branch). Then:
- open the web app, log in as usual, open Dashboard, Loans, Money Check, Expenses: all should load;
- `GET https://<your-render-url>/api/app-config` should return JSON.

## What changed for the web app
- Logins with a forged/expired/unsigned token are refused (correct tokens work as before).
- Expenses list no longer crashes.
- Owner routes refuse when OWNER_TOKEN is unset.
- New monthly bills use the new price: max(30,000, 1,000 x active members). Existing bills are unchanged.
- Premium (owner page, column renamed from "SMS reminders") now also opens profit sharing. "Unlock Profits" still works on its own.
- Profit sharing uses the debts-first rule (Hisa, then Hisa Anzia, then Jamii).
- Rejesho can carry a payment date; every repayment is written to the audit log.
- Push notifications after each recorded entry (only reaches members who use the app).
Everything else: requests without `Authorization: Bearer` take the old code paths.

## Rollback
Redeploy the previous commit on Render. The SQL in step 2 can stay (unused columns/tables are harmless).
