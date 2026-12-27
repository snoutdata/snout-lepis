# Changelog

Changes that matter to people who run Lepis themselves, by date.

## 2026-12-27

**Security fixes. If you built Lepis before this date, please build it again, also if you have one server.**

- **Login settings stay with the client that gave them.** In transaction mode, the default, a client could get a
  connection with the settings another client of the same database user had given at login, such as
  `options=-c search_path=...`. If your policies or schemas depend on such a setting, that client could see or change
  rows that were not meant for it. All earlier builds are affected, on one server too. Until you update: give the
  setting with `SET` after connecting, or with `SET LOCAL` in the transaction.
- **`RESET ALL` and `DISCARD ALL` reach every server.** With tables over several servers, they cleaned only the main
  one, so the next user of a pooled connection could see rows of the user before. All earlier builds are affected.
  Until you update: reset the setting by its name.

**Fixed**

- A transaction whose statement Lepis refused stays failed until its end, as on Postgres.
- With tables over several servers: a join of a table with itself, or a window over all rows, could give a wrong
  number to a driver that reads binary values.
- With tables over several servers: a COMMIT sent together with the close of a cursor, or prepared under a name, works
  as on Postgres.
