# Rails' nested transactions, as an app writes them: a SAVEPOINT straight after the BEGIN, an empty statement
# in a transaction that failed, and ROLLBACK AND CHAIN.
require "active_record"

DSN, WHERE = ARGV
ActiveRecord::Base.establish_connection(DSN)

class Nested < ActiveRecord::Base
  self.table_name = "nested"
end

$right = $wrong = $refused = 0

# Rows as Postgres leaves them. With the rows on two servers it may be refused, and then nothing is written.
def check(name, want)
  Nested.delete_all
  said = nil
  begin
    yield
  rescue ActiveRecord::StatementInvalid => e
    said = e.cause.respond_to?(:result) && e.cause.result&.error_field(PG::PG_DIAG_SQLSTATE) || e.message
  end
  ActiveRecord::Base.connection_pool.disconnect!
  got = Nested.order(:id).pluck(:id)
  if got == want && said.nil?
    $right += 1
  elsif WHERE == "two-servers" && got == [] && said == "0A000"
    $right += 1
    $refused += 1
  else
    $wrong += 1
    puts "WRONG #{WHERE} rails #{name}: rows #{got} and #{said.inspect}, not #{want}"
  end
end

check("requires_new in a transaction", [1]) do
  Nested.transaction { Nested.transaction(requires_new: true) { Nested.create!(id: 1) } }
end
check("an inner one rolled back", [3]) do
  Nested.transaction do
    Nested.transaction(requires_new: true) do
      Nested.create!(id: 1)
      raise ActiveRecord::Rollback
    end
    Nested.create!(id: 3)
  end
end
check("an inner one that fails", [3]) do
  Nested.transaction do
    begin
      Nested.transaction(requires_new: true) do
        Nested.create!(id: 1)
        Nested.insert!({ id: 1 })
      end
    rescue ActiveRecord::RecordNotUnique
    end
    Nested.create!(id: 3)
  end
end
check("three deep", [1, 2]) do
  Nested.transaction do
    Nested.transaction(requires_new: true) do
      Nested.transaction(requires_new: true) { Nested.create!(id: 1) }
      Nested.create!(id: 2)
    end
  end
end
check("create_or_find_by in a transaction", [5]) do
  Nested.transaction do
    Nested.create_or_find_by!(id: 5)
    Nested.create_or_find_by!(id: 5)
  end
end
if $refused == 5
  $wrong += 1
  puts "WRONG #{WHERE} rails: every case was refused, so nothing was shown"
end
puts "#{WHERE} rails #{ActiveRecord.version}: #{$right} right, #{$wrong} wrong, #{$refused} of them refused"
exit($wrong > 0 ? 1 : 0)
