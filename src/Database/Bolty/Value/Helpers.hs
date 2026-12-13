-- | Internal wire module. Not part of the public API.
module Database.Bolty.Value.Helpers
  ( -- * Version helpers
    isNewVersion
  , versionMajor
  , versionMinor
  , supportsLogonLogoff
  , supportsTelemetry
    -- * Structure signature bytes
  , sigNode, sigRel, sigURel, sigPath
  , sigDate, sigTime, sigLocalTime, sigDateTime, sigDateTimeZoneId, sigLocalDateTime, sigDuration
  , sigPoint2D, sigPoint3D
  ) where

import           Data.Bits                         (shiftR, (.&.))
import           Data.PackStream.Ps                (Tag)
import           Data.Word                         (Word32, Word8)

import           Database.Bolty.Connection.Version (Version(..))


-- | Check whether a negotiated 'Version' uses the v3+ handshake format.
isNewVersion :: Version -> Bool
isNewVersion Version{major} = major >= 3

-- | Extract the major version from a raw negotiated version Word32.
-- The server responds with @[0, 0, minor, major]@.
versionMajor :: Word32 -> Word8
versionMajor v = fromIntegral (v .&. 0xFF)

-- | Extract the minor version from a raw negotiated version Word32.
versionMinor :: Word32 -> Word8
versionMinor v = fromIntegral ((v `shiftR` 8) .&. 0xFF)

-- | Bolt 5.1+ uses @LOGON@\/@LOGOFF@ instead of credentials in @HELLO@.
supportsLogonLogoff :: Version -> Bool
supportsLogonLogoff v = v >= Version { major = 5, minor = 1 }

-- | Bolt 5.4+ supports the @TELEMETRY@ message.
supportsTelemetry :: Version -> Bool
supportsTelemetry v = v >= Version { major = 5, minor = 4 }

-- | Structure signature bytes for graph types (Node, Relationship, UnboundRelationship, Path).
sigNode, sigRel, sigURel, sigPath :: Tag
sigNode = 0x4E  -- 78  'N'
sigRel  = 0x52  -- 82  'R'
sigURel = 0x72  -- 114 'r'
sigPath = 0x50  -- 80  'P'

-- | Structure signature bytes for temporal types.
sigDate, sigTime, sigLocalTime, sigDateTime, sigDateTimeZoneId, sigLocalDateTime, sigDuration :: Tag
sigDate            = 0x44  -- 68  'D'
sigTime            = 0x54  -- 84  'T'
sigLocalTime       = 0x74  -- 116 't'
sigDateTime        = 0x49  -- 73  'I' (BOLT v5+ / 4.3-4.4 with patch_bolt utc)
sigDateTimeZoneId  = 0x69  -- 105 'i' (BOLT v5+ / 4.3-4.4 with patch_bolt utc)
sigLocalDateTime   = 0x64  -- 100 'd'
sigDuration        = 0x45  -- 69  'E'

-- | Structure signature bytes for spatial point types.
sigPoint2D, sigPoint3D :: Tag
sigPoint2D = 0x58  -- 88  'X'
sigPoint3D = 0x59  -- 89  'Y'
