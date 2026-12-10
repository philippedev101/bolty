-- | Internal module. Not part of the public API.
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

import           Data.Bits (shiftR, (.&.))
import           Data.Word (Word8, Word32)


-- | Check whether a negotiated version uses the v3+ handshake format.
isNewVersion :: Word32 -> Bool
isNewVersion v = versionMajor v >= 3

-- | Extract the major version from a negotiated version Word32.
-- The server responds with @[0, 0, minor, major]@.
versionMajor :: Word32 -> Word8
versionMajor v = fromIntegral (v .&. 0xFF)

-- | Extract the minor version from a negotiated version Word32.
versionMinor :: Word32 -> Word8
versionMinor v = fromIntegral ((v `shiftR` 8) .&. 0xFF)

-- | Bolt 5.1+ uses @LOGON@\/@LOGOFF@ instead of credentials in @HELLO@.
supportsLogonLogoff :: Word32 -> Bool
supportsLogonLogoff v = (versionMajor v, versionMinor v) >= (5, 1)

-- | Bolt 5.4+ supports the @TELEMETRY@ message.
supportsTelemetry :: Word32 -> Bool
supportsTelemetry v = (versionMajor v, versionMinor v) >= (5, 4)

-- | Structure signature bytes for graph types (Node, Relationship, UnboundRelationship, Path).
sigNode, sigRel, sigURel, sigPath :: Word8
sigNode = 78
sigRel  = 82
sigURel = 114
sigPath = 80

-- | Structure signature bytes for temporal types.
sigDate, sigTime, sigLocalTime, sigDateTime, sigDateTimeZoneId, sigLocalDateTime, sigDuration :: Word8
sigDate            = 0x44  -- 68
sigTime            = 0x54  -- 84
sigLocalTime       = 0x74  -- 116
sigDateTime        = 0x49  -- 73  (BOLT v5+ / 4.3-4.4 with patch_bolt utc)
sigDateTimeZoneId  = 0x69  -- 105 (BOLT v5+ / 4.3-4.4 with patch_bolt utc)
sigLocalDateTime   = 0x64  -- 100
sigDuration        = 0x45  -- 69

-- | Structure signature bytes for spatial point types.
sigPoint2D, sigPoint3D :: Word8
sigPoint2D = 0x58  -- 88
sigPoint3D = 0x59  -- 89
