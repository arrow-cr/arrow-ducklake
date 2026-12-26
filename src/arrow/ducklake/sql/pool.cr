module Arrow
  module DuckLake
    module SQL
      # :nodoc:
      #
      # The cause ended a database connection.
      class BrokenConnection < Exception
      end

      # :nodoc:
      #
      # Keeps idle database connections of type `T` for reuse. `T#close` closes one.
      class ConnectionPool(T)
        # Most idle connections to keep.
        LIMIT = 8

        @lock = Sync::Mutex.new
        @idle = [] of T
        @closed = false

        def initialize(&@connect : -> T)
        end

        # Yields a connection that nobody else uses. It is kept for later unless the block raises
        # `BrokenConnection`.
        def with(& : T -> _) : Nil
          connection = checkout
          begin
            yield connection
          rescue ex
            ex.is_a?(BrokenConnection) ? discard(connection) : release(connection)
            raise ex
          end
          release(connection)
        end

        # Connects once to find problems early.
        def check : Nil
          release(checkout)
        end

        def close : Nil
          @lock.synchronize do
            @closed = true
            @idle.each { |connection| discard(connection) }
            @idle.clear
          end
        end

        # Closes the connections that are not in use.
        def clear : Nil
          @lock.synchronize do
            @idle.each { |connection| discard(connection) }
            @idle.clear
          end
        end

        private def checkout : T
          idle = @lock.synchronize do
            raise DuckLakeError.new("The DuckLake catalog is closed") if @closed
            @idle.pop?
          end
          idle || @connect.call
        end

        private def release(connection : T) : Nil
          keep = @lock.synchronize do
            next false if @closed || @idle.size >= LIMIT
            @idle << connection
            true
          end
          discard(connection) unless keep
        end

        private def discard(connection : T) : Nil
          connection.close
        rescue Exception
          # The server is gone already.
        end
      end
    end
  end
end
