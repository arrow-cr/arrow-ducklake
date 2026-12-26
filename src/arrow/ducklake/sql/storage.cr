module Arrow
  module DuckLake
    module SQL
      # Finds the files of a lake in an object store.
      #
      # The catalog holds paths relative to its data path, or absolute paths and URLs. The part of
      # them that comes before the keys of the store is `root`, such as `s3://bucket/`.
      class Storage
        getter store : ::ObjectStore
        # Where the lake keeps its files, ending in a slash.
        getter data_path : String
        # Prefix of every full path that is not part of the key in the store.
        getter root : String

        def initialize(@store : ::ObjectStore, data_path : String, root : String? = nil)
          data_path = data_path.lchop("file://")
          @data_path = data_path.empty? || data_path.ends_with?('/') ? data_path : "#{data_path}/"
          @root = root || @data_path.match(/\A[a-zA-Z][a-zA-Z0-9+.-]*:\/\/[^\/]*\//).try(&.[0]) || ""
          unless @data_path.starts_with?(@root)
            raise ArgumentError.new("The data path #{@data_path.inspect} is not under #{@root.inspect}")
          end
        end

        # Returns `true` if both are the same directory.
        def self.same_path?(a : String, b : String) : Bool
          a, b = {a, b}.map(&.lchop("file://").rstrip('/'))
          a == b || !(a.includes?("://") || b.includes?("://")) && ::File.expand_path(a) == ::File.expand_path(b)
        end

        # Whether new data files are encrypted.
        property? encrypts = false

        # Where to read data files from, as plain ones: `#store`, unless some are encrypted.
        def files : ::ObjectStore
          @lock.synchronize { @decrypting } || @store
        end

        # Reads the encryption key in the catalog of the file at `path`, and remembers it for `#files`.
        def encryption_key(path : String, text : String?) : EncryptionKey?
          return if text.nil? || text.empty?
          EncryptionKey.parse(text).tap { |key| remember(path, key) }
        end

        @lock = Sync::Mutex.new
        @decrypting : DecryptingStore?

        private def remember(path : String, key : EncryptionKey) : Nil
          @lock.synchronize { @decrypting ||= DecryptingStore.new(@store) }.add(key(path), key)
        end

        # Writes a Parquet file with a footer of `footer_size` bytes, encrypted if the lake is.
        # Returns its size, that of its footer, and its key.
        def put_parquet(path : String, data : Bytes, footer_size : Int64) : {Int64, Int64, EncryptionKey?}
          if encrypts?
            key = EncryptionKey.generate
            data, footer_size = Encryption.encrypt(data, key)
            remember(path, key)
          end
          put(path, data)
          {data.size.to_i64, footer_size, key}
        end

        # Returns the full path of `path`, which is relative to `base` if `relative`.
        def resolve(path : String, relative : Bool, base : String = @data_path) : String
          relative ? "#{base}#{path}" : path
        end

        # Returns the full path of a file, like `#resolve`.
        def file(path : String, relative : Bool, base : String) : String
          raise DuckLakeError.new("Corrupt DuckLake catalog: #{path.inspect} is not the path of a file") if path.empty? || path.ends_with?('/') || path.includes?('\0')
          resolve(path, relative, base)
        end

        # Returns the key in the object store of the full path `path`.
        def key(path : String) : String
          path = path.lchop("file://")
          return path if @root.empty? && !path.includes?("://")
          unless !@root.empty? && path.starts_with?(@root)
            raise Arrow::UnsupportedError.new("DuckLake file #{path.inspect} is outside of the object store at #{@root.empty? ? "the local file system" : @root.inspect}")
          end
          path[@root.size..]
        end

        # Returns `path` as the catalog stores it: relative to `base` if it is below it.
        def relative(path : String, base : String = @data_path) : {String, Bool}
          !base.empty? && path.starts_with?(base) ? {path[base.size..], true} : {path, base.empty?}
        end

        # Returns the bytes of a small file.
        def get(path : String) : Bytes
          @store.get(key(path))
        rescue ex : ::ObjectStore::NotFoundError
          raise NotFoundError.new("DuckLake file #{path.inspect} does not exist", cause: ex)
        rescue ex : ::ObjectStore::Error | IO::Error
          raise StorageError.new("DuckLake cannot read file #{path.inspect}: #{ex.message}", cause: ex)
        end

        # Returns the size of a file.
        def size(path : String) : Int64
          DuckLake.storing("find file #{path.inspect}") { @store.head_size(key(path)) }
        end

        # Returns `true` if a file exists.
        def exists?(path : String) : Bool
          DuckLake.storing("look for file #{path.inspect}") { @store.exists?(key(path)) }
        end

        # Writes a file.
        def put(path : String, data : Bytes) : Nil
          DuckLake.storing("write file #{path.inspect}") { @store.put(key(path), data) }
        end

        # Deletes a file if it exists.
        def delete(path : String) : Nil
          @lock.synchronize { @decrypting }.try(&.forget(key(path)))
          DuckLake.storing("delete file #{path.inspect}") { @store.delete(key(path)) }
        rescue NotFoundError
          # It is already gone.
        end

        # Returns the full path of every file below the data path.
        def list : Array(String)
          full_paths(DuckLake.storing("list #{@data_path.inspect}") { @store.list(key(@data_path)) })
        end

        # Files that the catalog does not know get deleted. A store that names them in another way
        # than the catalog, such as `/lake/x` as `lake/x`, would lose them all.
        private def full_paths(keys : Array(String)) : Array(String)
          base = Storage.normal_path(@data_path)
          keys.map do |key|
            path = "#{@root}#{key}"
            next path if Storage.normal_path(path).starts_with?(base)
            raise DuckLakeError.new("The object store lists file #{key.inspect}, which is not below the data path #{@data_path.inspect}. Give the store_root that precedes its keys in the catalog")
          end
        end

        # Paths to the same file can be written in several ways.
        def self.normal_path(path : String) : String
          return path.squeeze('/') if path.includes?("://")
          ::File.expand_path(path)
        end

        # Whether the files are in the file system.
        def local? : Bool
          @store.is_a?(::ObjectStore::LocalObjectStore)
        end

        # Returns `true` if the object store can have a file at `path`.
        def key?(path : String) : Bool
          key(path)
          true
        rescue Arrow::UnsupportedError
          false
        end

        # Describes a local file, which links can give several paths. Returns `nil` if there is none, or if the store is another.
        def local_info(path : String) : ::File::Info?
          store = @store.as?(::ObjectStore::LocalObjectStore) || return
          ::File.info?(store.root.empty? ? key(path) : ::File.join(store.root, key(path)))
        rescue ::File::Error | Arrow::UnsupportedError
          nil
        end

        # Returns the path to keep for `path`, which must not depend on the working directory unless the data path does.
        def lasting(path : String) : String
          store = @store.as?(::ObjectStore::LocalObjectStore)
          return path if store.nil? || !store.root.empty? || !@root.empty? || path.includes?("://") || path.starts_with?('/') || !@data_path.starts_with?('/')
          ::File.expand_path(path)
        end

        # Returns the full paths of the partly written files that killed writers left behind.
        def temporary_files : Array(String)
          full_paths(Leftovers.temporary_files(@store, key(@data_path), /\.(parquet|puffin)\z/))
        end
      end
    end
  end
end
