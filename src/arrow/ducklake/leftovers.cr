module Arrow
  module DuckLake
    # :nodoc:
    #
    # Finds what killed writers left behind.
    module Leftovers
      extend self

      # How old a file must be by default before it counts as forgotten rather than about to be committed.
      DEFAULT_AGE = 2.days

      # Returns the partly written files in `prefix`, and below it if `deep`, a directory or the empty string,
      # whose final names match `names`. `LocalObjectStore` writes to them before it renames
      # them, and does not list them.
      def temporary_files(store : ::ObjectStore, prefix : String, names : Regex, deep : Bool = true) : Array(String)
        found = [] of String
        return found unless store.is_a?(::ObjectStore::LocalObjectStore)
        folders = [prefix.empty? || prefix.ends_with?('/') ? prefix : "#{prefix}/"]
        while folder = folders.pop?
          directory = ::File.expand_path(store.root.empty? ? folder : ::File.join(store.root, folder))
          children(directory).each do |name|
            if (match = name.match(/\A(.+)\.tmp\.[^.]+\z/)) && match[1].matches?(names)
              found << "#{folder}#{name}"
            elsif deep && DuckLake.storing("list #{directory.inspect}") { ::File.info?(::File.join(directory, name), follow_symlinks: false) }.try(&.directory?)
              folders << "#{folder}#{name}/"
            end
          end
        end
        found
      end

      # Returns the time of the last change of a file, or `nil` if the store does not know it or
      # the file is gone.
      def last_modified(store : ::ObjectStore, path : String) : Time?
        DuckLake.storing("find file #{path.inspect}") { store.head(path).last_modified }
      rescue NotFoundError
        nil
      end

      # Returns `true` if the file did not change since `limit`. `started` is when the search began:
      # without a time, a file is only old if the caller means every file.
      def old?(store : ::ObjectStore, path : String, limit : Time, started : Time) : Bool
        changed = last_modified(store, path)
        changed ? changed < limit : limit >= started
      end

      private def children(directory : String) : Array(String)
        DuckLake.storing("list #{directory.inspect}") { ::Dir.children(directory) }
      rescue NotFoundError
        [] of String
      end
    end
  end
end
