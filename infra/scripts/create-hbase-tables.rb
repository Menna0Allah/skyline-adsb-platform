# HBase namespace and tables of the platform (ARCHITECTURE §3.5, DATA_CONTRACTS §9).
# Run by create-hbase-tables.sh inside hbase-master (`hbase org.jruby.Main <this file>`):
#   make hbase-tables
# Plain JRuby on the HBase Java Admin API (not the interactive shell, which echoes every line).
# Idempotent: what exists is left alone (never dropped or altered); then every table is checked
# against the contract and the script exits 1 on a mismatch.
java_import org.apache.hadoop.hbase.HBaseConfiguration
java_import org.apache.hadoop.hbase.HConstants
java_import org.apache.hadoop.hbase.NamespaceDescriptor
java_import org.apache.hadoop.hbase.TableName
java_import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder
java_import org.apache.hadoop.hbase.client.ConnectionFactory
java_import org.apache.hadoop.hbase.client.TableDescriptorBuilder
java_import org.apache.hadoop.hbase.io.compress.Compression
java_import org.apache.hadoop.hbase.io.encoding.DataBlockEncoding
java_import org.apache.hadoop.hbase.regionserver.BloomType
java_import org.apache.hadoop.hbase.util.Bytes

NAMESPACE = ENV.fetch('HBASE_NAMESPACE')
TTL_365D = 365 * 24 * 3600

# One column family: 1 version (only the latest value matters), row bloom filter (point lookups
# by row key), Snappy (pure Java in HBase 2.6), FAST_DIFF (row keys share long prefixes).
def family(name, ttl: nil, in_memory: false, encoding: true)
  b = ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(name))
                                   .setMaxVersions(1)
                                   .setBloomFilterType(BloomType::ROW)
                                   .setCompressionType(Compression::Algorithm::SNAPPY)
                                   .setInMemory(in_memory)
  b.setDataBlockEncoding(DataBlockEncoding::FAST_DIFF) if encoding
  b.setTimeToLive(ttl) if ttl
  b.build
end

# name => families, split keys (regions = split keys + 1), TTL of every family (nil = forever)
TABLES = {
  # Row key = hex (24-bit ICAO address, lowercase, already uniform): 8 regions split on the first
  # hex digit [..2) [2..4) … [e..). Non-ICAO addresses start with '~' and sort into the last one.
  # s = latest state (small, read on every lookup: in-memory priority);
  # c = counters (absolute values written by the job, so re-writes are idempotent).
  ENV.fetch('HBASE_TABLE_AIRCRAFT') => {
    families: [family('s', in_memory: true), family('c', encoding: false)],
    splits: %w[2 4 6 8 a c e],
    ttl: nil
  },
  # Row key = hex#<Long.MAX_VALUE - start_ts>: newest flight first within one aircraft. Same leading
  # hex digit, so 4 regions split the same way. Cells expire after 365 days.
  ENV.fetch('HBASE_TABLE_FLIGHTS') => {
    families: [family('f', ttl: TTL_365D)],
    splits: %w[4 8 c],
    ttl: TTL_365D
  }
}.freeze

conn = ConnectionFactory.createConnection(HBaseConfiguration.create)
admin = conn.getAdmin
ok = true
begin
  if admin.listNamespaces.to_a.include?(NAMESPACE)
    puts "namespace #{NAMESPACE}: exists"
  else
    admin.createNamespace(NamespaceDescriptor.create(NAMESPACE).build)
    puts "namespace #{NAMESPACE}: created"
  end

  TABLES.each do |name, spec|
    tn = TableName.valueOf(name)
    if admin.tableExists(tn)
      puts "table #{name}: exists (left unchanged)"
    else
      desc = TableDescriptorBuilder.newBuilder(tn).setColumnFamilies(spec[:families]).build
      admin.createTable(desc, spec[:splits].map { |k| Bytes.toBytes(k) }.to_java(Java::byte[]))
      puts "table #{name}: created"
    end
  end

  # --- Check every table against the contract ---------------------------------------------------
  TABLES.each do |name, spec|
    tn = TableName.valueOf(name)
    fams = admin.getDescriptor(tn).getColumnFamilies.to_a
    got = {
      families: fams.map { |f| Bytes.toString(f.getName) }.sort,
      regions: admin.getRegions(tn).size,
      ttl: fams.map { |f| f.getTimeToLive == HConstants::FOREVER ? nil : f.getTimeToLive }.uniq,
      enabled: admin.isTableEnabled(tn)
    }
    want = {
      families: spec[:families].map { |f| Bytes.toString(f.getName) }.sort,
      regions: spec[:splits].size + 1,
      ttl: [spec[:ttl]],
      enabled: true
    }
    good = got == want
    ok &&= good
    ttl = got[:ttl].first.nil? ? 'forever' : "#{got[:ttl].first / 86_400}d"
    puts format('check %-14s families=%-4s regions=%d ttl=%-7s enabled=%s  %s',
                name, got[:families].join(','), got[:regions], ttl, got[:enabled],
                good ? 'OK' : "MISMATCH, expected #{want}")
  end
ensure
  admin.close
  conn.close
end
exit(ok ? 0 : 1)
