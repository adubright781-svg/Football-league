# eFootball League Hub (with email verification and sign-in alerts)

Sign up with an email, confirm it with a 6-digit code, get an email alert on every sign-in. Live scores, chat and the league table sync to everyone instantly. No dependencies: only Node 18+.

## 1. Set up Resend (5 minutes)
1. Create an account at resend.com.
2. **Domains → Add domain**, add the DNS records it shows, wait until it says *Verified*. (Without a verified domain Resend only lets you email your own address.)
3. **API Keys → Create API key** (sending access). Copy it.
4. Pick a sender, e.g. `League Hub <noreply@yourdomain.com>`.

## 2. Deploy on Render
1. Put this folder in a GitHub repo and, on render.com, choose **New → Blueprint** (it reads `render.yaml`).
2. When asked, fill in `RESEND_API_KEY` and `FROM_EMAIL`. `SESSION_SECRET` is generated for you.
3. Open the URL Render gives you. Share it with your friends.

**Important:** accounts and league data are saved in `DATA_DIR`. On Render the disk in `render.yaml` needs a paid plan. On a free plan with no disk, everything resets whenever the server restarts. Any host with a persistent disk works (Railway, Fly.io, a VPS).

## Run locally
```
node server.js        # http://localhost:3000
node test.js          # end-to-end check
node test-engine.js   # league, cup and relegation rules
```
With no `RESEND_API_KEY`, emails are printed in the terminal instead of sent, so you can try the whole flow.

## Leagues, cups and relegation
- The first 15 people to sign up go to League 1, the next 15 to League 2, and so on. Everyone plays everyone else in their own league.
- When the league season is over, the organiser taps **Start Champions & Copa League** (More tab). The top 5 of every league enter the Champions League, and 6th to 10th enter the Copa League.
- **End season** moves the bottom 3 of each league (only places below 10th) down a division and brings the top 3 of the division below up, then creates the next season's fixtures. The organiser is the first person who signed up.
- Change the numbers (15 / 5 / 5 / 3) in the first line of the league engine in `public/index.html` and in `server.js`.

## Kick-off times
Every fixture gets a kick-off time automatically: **weekday evenings (18:00 to 21:30)** and **Saturday and Sunday mornings (08:00 to 11:30)**, in 30-minute slots with one match per slot so the single TikTok live can show every match. Change the slot lists (`WEEKDAY_SLOTS`, `WEEKEND_SLOTS`) in `server.js` and `public/index.html`. Times follow the server's time zone: `render.yaml` sets `TZ=Africa/Accra`. At kick-off time everyone with the page open gets an alert, and the organiser taps Kick off. The organiser can tap **Re-arrange kick-off times** (Fixtures tab) to reschedule everything still to play.

## Demo betting (play coins only)
Everyone starts with 1,000 play coins and can bet 10 to 500 on a home win, draw or away win for upcoming matches (Bets tab). Odds come from each player's results this season and are fixed by the server when the bet is placed. Bets close at kick-off, nobody can bet on their own match, and bets pay out automatically at full time. Players with under 10 coins and no open bets can claim 100 free coins. **No real money is used anywhere.** Do not turn this into real-money betting: that is regulated and needs a licence.

## What it does and doesn't do
- Email codes expire after 10 minutes, allow 5 tries, and sign-in endpoints are rate limited. Passwords are hashed with scrypt; sessions are signed HttpOnly cookies.
- Match results come from whoever taps Goal. eFootball has no public live-score feed.
- No SMS: Resend only sends email. Texting needs a different provider (e.g. Twilio).
- Not included yet: password reset.
