import java.io.*;
import java.sql.*;
import java.util.*;
import org.postgresql.PGConnection;

/** pgJDBC: server-side prepared statements, a cursor by fetch size, a batch, and COPY both ways. */
public class Check {
	static int right, wrong;
	static String where;

	static void check(String name, Object got, Object want) {
		if (Objects.equals(got, want)) { right++; return; }
		wrong++;
		System.out.println("WRONG " + where + " jdbc " + name + ": " + got + ", not " + want);
	}

	static Object one(Connection c, String sql, Object... a) throws SQLException {
		try (PreparedStatement s = c.prepareStatement(sql)) {
			for (int i = 0; i < a.length; i++) s.setObject(i + 1, a[i]);
			try (ResultSet r = s.executeQuery()) { r.next(); return r.getObject(1); }
		} catch (SQLException e) { return "error " + e.getSQLState(); }
	}

	/** What was read in parts and what was prepared is closed in the batch of the transaction's end. Its rows are on both servers. */
	static void ends(Connection c, String mode) throws SQLException {
		for (String how : new String[] {"kept", "undone", "kept again"}) {
			Object said = "no error";
			try {
				try (PreparedStatement s = c.prepareStatement("update public.t set v = ? where id = ?")) {
					for (long i = 1; i <= 8; i++) { s.setString(1, how); s.setLong(2, i); s.executeUpdate(); }
				}
				for (int parts = 1; parts <= 3; parts++)
					try (PreparedStatement s = c.prepareStatement("select g from public.t, generate_series(1, 7) g where id = ? order by g")) {
						s.setFetchSize(2);
						s.setLong(1, 3L);
						try (ResultSet r = s.executeQuery()) { for (int i = 0; i < parts * 2 - 1; i++) r.next(); check(mode + ": read in parts", r.getInt(1), parts * 2 - 1); }
					}
				if (how.equals("undone")) c.rollback(); else c.commit();
			} catch (SQLException e) { said = "error " + e.getSQLState() + " " + e.getMessage(); c.rollback(); }
			check(mode + ": the end of a transaction read in parts, " + how, said, "no error");
			// Outside a transaction: with its BEGIN in one batch a read of several servers is refused.
			c.setAutoCommit(true);
			check(mode + ": what stands then", one(c, "select count(*) from public.t where id < 9 and v = ?", how), how.equals("undone") ? 0L : 8L);
			c.setAutoCommit(false);
		}
	}

	public static void main(String[] a) throws Exception {
		where = a[1];
		for (String mode : new String[] {"extended", "extendedForPrepared", "simple"}) {
			try (Connection c = DriverManager.getConnection(a[0] + "&prepareThreshold=1&socketTimeout=10&preferQueryMode=" + mode)) {
				c.createStatement().execute("delete from public.t");
				for (int i = 0; i < 3; i++) check(mode + ": prepared", one(c, "select ?::int + 1", i), i + 1);
				check(mode + ": an error", one(c, "select v from public.nothing where id = ?", 1L), "error 42P01");
				check(mode + ": after it", one(c, "select 1"), 1);
				try (PreparedStatement s = c.prepareStatement("insert into public.t (id, v) values (?, ?)")) {
					for (long i = 1; i <= 300; i++) { s.setLong(1, i); s.setString(2, "b"); s.addBatch(); }
					Object done;
					try { done = Arrays.stream(s.executeBatch()).sum(); } catch (SQLException e) { done = "error " + e.getSQLState(); }
					// Rows of several servers with one Sync.
					check(mode + ": a batch", done, where.equals("two-servers") && !mode.equals("simple") ? "error 0A000" : 300);
					if (done.equals("error 0A000"))
						for (long i = 1; i <= 20; i++) { s.setLong(1, i); s.setString(2, "b"); s.executeUpdate(); }
				}
				var copy = c.unwrap(PGConnection.class).getCopyAPI();
				check(mode + ": copy in", copy.copyIn("copy public.t from stdin", new StringReader("1001\tx\n1002\ty\n")), 2L);
				StringWriter w = new StringWriter();
				copy.copyOut("copy (select v from public.t where id = 1002) to stdout", w);
				check(mode + ": copy out", w.toString(), "y\n");
				c.setAutoCommit(false);
				// The first statement of a transaction goes with its BEGIN.
				check(mode + ": a row in a transaction", one(c, "select v from public.t where id = ?", 5L), "b");
				try (PreparedStatement s = c.prepareStatement("select id from public.t where id = any (?) order by id")) {
					s.setArray(1, c.createArrayOf("bigint", new Object[] {5L, 6L, 7L}));
					List<Long> got = new ArrayList<>();
					try (ResultSet r = s.executeQuery()) { while (r.next()) got.add(r.getLong(1)); }
					check(mode + ": rows in a transaction", got, List.of(5L, 6L, 7L));
				}
				c.commit();
				ends(c, mode);
			}
		}
		System.out.println(where + " jdbc: " + right + " right, " + wrong + " wrong");
		System.exit(wrong > 0 || right < 60 ? 1 : 0);
	}
}
