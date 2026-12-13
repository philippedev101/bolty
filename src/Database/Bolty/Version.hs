-- | BOLT protocol version representation and wire word encoding\/decoding.
--
-- Re-exported from "Database.Bolty" and "Database.Bolty.Types".
module Database.Bolty.Version
  ( Version(..)
  , formatVersion
  , decodeVersion
  , encodeVersion
  ) where

import           Data.Bits           (shiftL, shiftR, (.&.), (.|.))
import           Data.Kind           (Type)
import           Data.Ord            (comparing)
import qualified Data.Text           as T
import           Data.Word           (Word32, Word8)

import           Database.Bolty.Util (showDecimal)


-- | A BOLT protocol version (@major.minor@).
--
-- Note: field order matches the Bolt wire layout (@minor@ then @major@);
-- prefer record syntax such as @Version { major = 5, minor = 4 }@.
-- The 'Ord' instance compares 'major' first, then 'minor'.
type Version :: Type
data Version = Version
  { minor :: {-# UNPACK #-} !Word8
  -- ^ Protocol minor version (e.g. @4@ in Bolt @5.4@).
  , major :: {-# UNPACK #-} !Word8
  -- ^ Protocol major version (e.g. @5@ in Bolt @5.4@).
  }
  deriving stock (Eq, Show)

instance Ord Version where
  compare = comparing major <> comparing minor

-- | Format a 'Version' as @\"major.minor\"@ (for example, @\"5.4\"@).
formatVersion :: Version -> T.Text
formatVersion Version{minor, major} = showDecimal major <> "." <> showDecimal minor

-- | Decode a negotiated Bolt version word (@[0, 0, minor, major]@) into a 'Version'.
decodeVersion :: Word32 -> Version
decodeVersion v = Version
  { minor = fromIntegral ((v `shiftR` 8) .&. 0xFF)
  , major = fromIntegral (v .&. 0xFF)
  }

-- | Encode a 'Version' into its Bolt handshake response word (@[0, 0, minor, major]@).
encodeVersion :: Version -> Word32
encodeVersion Version{minor, major} =
  (fromIntegral minor `shiftL` 8) .|. fromIntegral major
