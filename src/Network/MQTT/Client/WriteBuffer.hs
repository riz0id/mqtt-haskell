-- | The memory the writer thread encodes each batch into, reused from one
-- batch to the next.
module Network.MQTT.Client.WriteBuffer
  (
    WriteBuffer (..),
    newWriteBuffer,
    fillWriteBuffer
  )
where

import Data.ByteString.Builder.Extra (BufferWriter, Next (..), byteStringCopy,
                                      runBuilder, smallChunkSize)
import Data.ByteString.Internal (ByteString (BS), mallocByteString)
import Data.IORef (IORef, newIORef, readIORef, writeIORef)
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
      (written, next) <- withForeignPtr buffer \ptr ->
        writer (ptr `plusPtr` used) (capacity - used)
      case next of
        Done -> do
          writeIORef ref (buffer, capacity)
          pure (BS buffer (used + written))
        More needed rest -> do
          (buffer', capacity') <- room buffer capacity (used + written) needed
          fill buffer' capacity' (used + written) rest
        Chunk (BS chunk size) rest -> do
          (buffer', capacity') <- room buffer capacity (used + written) size
          withForeignPtr buffer' \to ->
            withForeignPtr chunk \from ->
              copyBytes (to `plusPtr` (used + written)) from size
          fill buffer' capacity' (used + written + size) rest

    -- A buffer with room for this many bytes after those used, which it
    -- holds.
    room :: ForeignPtr Word8 -> Int -> Int -> Int -> IO (ForeignPtr Word8, Int)
    room buffer capacity used needed
      | used + needed <= capacity = pure (buffer, capacity)
      | otherwise = do
          larger <- mallocByteString capacity'
          withForeignPtr larger \to -> withForeignPtr buffer \from -> copyBytes to from used
          pure (larger, capacity')
      where
        capacity' :: Int
        capacity' = max (2 * capacity) (used + needed)
