# Connect the backend to loopay-dev (one time, ~5 minutes)

Everything here is for the **loopay-dev** Supabase project only.
Never copy anything from the **kikoba-app** project into these files; that one is live.

## 1. Get the database address (with password)
1. Open https://supabase.com/dashboard and click the **loopay-dev** project.
2. Click **Connect** (top of the page).
3. Choose the **Session pooler** tab and copy the URI. It looks like
   `postgresql://postgres.wdbgsgvfnmgrfayprikn:[YOUR-PASSWORD]@aws-....pooler.supabase.com:5432/postgres`
4. Replace `[YOUR-PASSWORD]` (brackets too) with the database password you chose when you
   created loopay-dev.
   - Forgot it? **Project Settings → Database → Reset database password**. This is safe on
     loopay-dev (nothing uses it yet). Avoid `@ : / ? #` in the new password.

## 2. Get the JWT secret
1. Still in loopay-dev: **Project Settings → JWT Keys**.
2. If you see a **Legacy JWT Secret**, click reveal and copy it.
   If there is no legacy secret, skip this; leave the line as it is and tell Claude.

## 3. Put both into the backend's dev file
Open PowerShell in the kikoba-app folder and run:

```
Copy-Item dev\.env.dev.example backend\.env.dev
notepad backend\.env.dev
```

In Notepad:
- `DEV_DATABASE_URL=` → paste the URI from step 1 (replace the whole `<...>` including `< >`).
- `SUPABASE_JWT_SECRET=` → paste the secret from step 2 (replace `<dev jwt secret>`).
- Save and close. This file is git-ignored; it never leaves your PC.

## 4. Create two test logins (for testing the app against real data)
loopay-dev → **Authentication → Users → Add user → Create new user**, tick **Auto Confirm User**:

| Email | Password |
|---|---|
| `asha.dev@example.com` | any password you like (admin of the test group) |
| `neema.dev@example.com` | any password you like (member of both test groups) |

The seed data has members with these emails, so the app links them automatically on first login.

## 5. Tell Claude one fact about the LIVE project (read-only)
kikoba-app (live) → **Project Settings → JWT Keys** → which key is "current":
**Legacy HS256 (shared secret)** or **ECC / RSA**? Just say which; don't copy any value.

## 6. Say "done"
Claude will then (without needing you): seed loopay-dev with fake data, run the web app against
it, build Stage 2 on branch `mobile-api` with tests, and connect the phone app to it.
Claude will still ask before anything touches the live database, deploys, or pushes.
