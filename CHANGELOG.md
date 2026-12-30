# Changelog

Changes that matter to people who run Lepis themselves, by date.

## 2026-12-30

**Security update. If your tables live on several servers, please update.**

- A column, CHECK or NOT NULL that you drop from a split table goes from all of its parts. If
  something of it is still stored, `/v1/status` lists it under `chunk_left`, with the statement that
  removes it.
- Adding a column back while its old values are still stored is refused, and the message says how to
  delete them.
- Adding a server that has rows of its own in a table your cluster also has is refused. The message
  names the table and says what to do. Nothing is changed.
- While part of a table moves or a server is added, a single statement that has to wait goes on by
  itself afterwards. Now and then an app hears 40001 instead and should send it again.
- A statement that is cancelled or runs into its time limit while part of a table moves or a server
  is replaced stays ended.
- A failed job can be resumed only while no later job has worked on the same tables. If one has,
  Lepis tells you which one, and you start a new job instead.
- Lepis writes and reads texts in its own statements the same way on every server, whatever that
  server's settings are.
- Tables in a database that isn't in UTF-8 keep their texts as they are when they are split or
  moved. If a text can't be converted to UTF-8, the job can stop with an error, and nothing is
  changed then. If you split such a table with an earlier version while an app wrote to it, please
  compare the rows from that time with your own records.

## 2026-12-28

**Security update. Please build Lepis again soon, also if you have one server.**

- **Very long statements are limited,** so one client can't slow down the others. A statement with many thousand operator
  signs or comments in a row, with no space between them, is now refused with 54001. Put spaces between them.
- **Roles and settings made with `SET` behave as on Postgres,** also when they are sent together with other statements.
- **Lepis's own sessions have a fixed `search_path`.** They use `pg_catalog` alone, whatever path the database has. Your
  checks, generated columns, indexes and triggers keep the path they had.
- **If you run Lepis yourself and a superuser made an event trigger in your database:** while Lepis works on your
  tables, its function finds names in `public` only when they are written with their schema. Otherwise the job stops
  with "does not exist". To fix it, give the function a path of its own:
  `alter function your_function() set search_path = public`.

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
