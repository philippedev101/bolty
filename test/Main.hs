module Main (main) where

import Test.Sandwich

import Test.Bolty.AesonSpec       (aesonSpec)
import Test.Bolty.DecodeSpec      (decodeSpec)
import Test.Bolty.EffectsSpec     (effectsSpec)
import Test.Bolty.MetadataSpec    (metadataSpec)
import Test.Bolty.PoolRoutingSpec (poolRoutingSpec)
import Test.Bolty.PoolWireSpec    (poolWireSpec)
import Test.Bolty.ProtocolSpec    (protocolSpec)
import Test.Bolty.RoutingWireSpec (routingWireSpec)
import Test.Bolty.SessionWireSpec (sessionWireSpec)
import Test.Bolty.WireConnSpec    (wireConnSpec)

main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do
  protocolSpec
  decodeSpec
  aesonSpec
  metadataSpec
  poolRoutingSpec
  effectsSpec
  wireConnSpec
  poolWireSpec
  routingWireSpec
  sessionWireSpec
