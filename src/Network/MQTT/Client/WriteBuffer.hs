-- | The memory the writer thread encodes each batch into, reused from one
-- batch to the next.
module Network.MQTT.Client.WriteBuffer
  (
    WriteBuffer (..),
    newWriteBuffer,
    fillWriteBuffer
  )
where

import Data.ByteString (ByteString)
import Data.ByteString.Builder.Extra (BufferWriter, Next (..), byteStringCopy,
                                      runBuilder, smallChunkSize)
import Data.ByteString.Internal (pattern BS, mallocByteString)
import Data.IORef (IORef, newIORef, writeIORef, readIORef)
import Data.Word (Word8)
import Foreign.ForeignPtr (ForeignPtr, withForeignPtr)
import Foreign.Marshal.Utils (copyBytes)
import Foreign.Ptr (plusPtr)

-- | A pinned buffer and its capacity, replaced by a larger one when a batch
-- does not fit.
newtype WriteBuffer = WriteBuffer (IORef (ForeignPtr Word8, Int))

newWriteBuffer :: IO WriteBuffer
newWriteBuffer = do
  buffer <- mallocByteString smallChunkSize
  WriteBuffer <$> newIORef (buffer, smallChunkSize)

-- | The chunks, copied one after another into the buffer. The result is
-- valid only until the next 'fillWriteBuffer' on the same buffer.
fillWriteBuffer :: WriteBuffer -> [ByteString] -> IO ByteString
fillWriteBuffer (WriteBuffer ref) chunks = do
  (buffer, capacity) <- readIORef ref
  fill buffer capacity 0 (runBuilder (foldMap byteStringCopy chunks))
  where
    fill :: ForeignPtr Word8 -> Int -> Int -> BufferWriter -> IO ByteString
    fill buffer capacity used writer = do
      (written, next) <- withForeignPtr buffer \ptr -> writer (ptr `plusPtr` used) (capacity - used)
      case next of
        Done -> do
          writeIORef ref (buffer, capacity)
          pure (BS buffer (used + written))
        More needed rest -> grow buffer capacity (used + written) needed rest
        Chunk chunk rest -> grow buffer capacity (used + written) 0 (runBuilder (byteStringCopy chunk) `andThen` rest)

    -- A buffer with room for this many more bytes, holding what is written.
    grow :: ForeignPtr Word8 -> Int -> Int -> Int -> BufferWriter -> IO ByteString
    grow buffer capacity used needed writer
      | used + needed <= capacity = fill buffer capacity used writer
      | otherwise = do
          larger <- mallocByteString capacity'
          withForeignPtr buffer \from -> withForeignPtr larger \to -> copyBytes to from used
          fill larger capacity' used writer
      where
        capacity' :: Int
        capacity' = max (2 * capacity) (used + needed)

-- | The first writer, then the second.
andThen :: BufferWriter -> BufferWriter -> BufferWriter
andThen first second ptr size = do
  (written, next) <- first ptr size
  pure
    ( written,
      case next of
        Done             -> More 0 second
        More needed rest -> More needed (rest `andThen` second)
        Chunk chunk rest -> Chunk chunk (rest `andThen` second)
    )
