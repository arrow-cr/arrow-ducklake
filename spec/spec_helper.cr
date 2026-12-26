require "file_utils"
require "spec"
require "../src/arrow-ducklake"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Arrow::MemoryPool ->)
  pool = Arrow::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end

def with_directory(&)
  path = File.tempname("ducklake")
  Dir.mkdir_p(path)
  begin
    yield path
  ensure
    FileUtils.rm_rf(path)
  end
end

# Yields a new lake with an SQLite catalog, its directory and a pool that must be empty at the end.
