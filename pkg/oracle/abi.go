package oracle

import (
	"errors"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
)

// abiJSON lists the TakapuOracle v1.0.0 entry points and errors the SDK uses.
const abiJSON = `[
{"type":"function","name":"seq","stateMutability":"view","inputs":[{"name":"maker","type":"address"}],"outputs":[{"name":"","type":"uint256"}]},
{"type":"function","name":"protocol","stateMutability":"view","inputs":[],"outputs":[{"name":"","type":"address"}]},
{"type":"function","name":"getPairMap","stateMutability":"view","inputs":[{"name":"maker","type":"address"}],"outputs":[{"name":"pairIds","type":"uint32[]"},{"name":"locations","type":"uint16[]"}]},
{"type":"function","name":"getPairMapHash","stateMutability":"view","inputs":[{"name":"maker","type":"address"}],"outputs":[{"name":"","type":"bytes32"}]},
{"type":"function","name":"getPriceSlot","stateMutability":"view","inputs":[{"name":"maker","type":"address"},{"name":"signer","type":"address"},{"name":"slotId","type":"uint8"}],"outputs":[{"name":"","type":"uint256"}]},
{"type":"function","name":"getPrice","stateMutability":"view","inputs":[{"name":"maker","type":"address"},{"name":"pairId","type":"uint32"}],"outputs":[{"name":"","type":"tuple","components":[{"name":"baseTick","type":"uint24"},{"name":"signedBlock","type":"uint32"},{"name":"signer","type":"address"}]}]},
{"type":"function","name":"domainSeparator","stateMutability":"view","inputs":[],"outputs":[{"name":"","type":"bytes32"}]},
{"type":"function","name":"pairMapDigest","stateMutability":"view","inputs":[{"name":"maker","type":"address"},{"name":"newSeq","type":"uint256"},{"name":"pairIds","type":"uint32[]"},{"name":"locations","type":"uint16[]"}],"outputs":[{"name":"","type":"bytes32"}]},
{"type":"function","name":"priceBatchDigest","stateMutability":"view","inputs":[{"name":"maker","type":"address"},{"name":"packedPrices","type":"uint256[]"}],"outputs":[{"name":"","type":"bytes32"}]},
{"type":"function","name":"setPairMap","stateMutability":"nonpayable","inputs":[{"name":"maker","type":"address"},{"name":"newSeq","type":"uint256"},{"name":"pairIds","type":"uint32[]"},{"name":"locations","type":"uint16[]"},{"name":"signature","type":"bytes"}],"outputs":[]},
{"type":"function","name":"updatePrices","stateMutability":"nonpayable","inputs":[{"name":"maker","type":"address"},{"name":"packedPrices","type":"uint256[]"},{"name":"signature","type":"bytes"}],"outputs":[]},
{"type":"error","name":"ZeroAddress","inputs":[]},
{"type":"error","name":"InvalidSignature","inputs":[]},
{"type":"error","name":"InvalidPairId","inputs":[]},
{"type":"error","name":"InvalidFrameSigner","inputs":[]},
{"type":"error","name":"InvalidPairMap","inputs":[]},
{"type":"error","name":"DuplicatePairId","inputs":[]},
{"type":"error","name":"DuplicatePairLocation","inputs":[]},
{"type":"error","name":"InvalidPairLocation","inputs":[]},
{"type":"error","name":"InvalidPairPosition","inputs":[]},
{"type":"error","name":"InvalidPricesLength","inputs":[]},
{"type":"error","name":"InvalidReservedBits","inputs":[]},
{"type":"error","name":"NoFreshPriceSlot","inputs":[]},
{"type":"error","name":"UninitializedPairMap","inputs":[]},
{"type":"error","name":"InvalidSignedBlock","inputs":[]},
{"type":"error","name":"SignedBlockInFuture","inputs":[]},
{"type":"error","name":"ProtocolNotConfigured","inputs":[]},
{"type":"error","name":"InvalidProtocol","inputs":[]},
{"type":"error","name":"MakerNotActive","inputs":[]},
{"type":"error","name":"InvalidSeq","inputs":[{"name":"currentSeq","type":"uint256"},{"name":"newSeq","type":"uint256"}]}
]`

var contractABI = mustABI(abiJSON)

func mustABI(s string) abi.ABI {
	parsed, err := abi.JSON(strings.NewReader(s))
	if err != nil {
		panic(err)
	}
	return parsed
}

// ABI returns the TakapuOracle entry points and errors used by the SDK.
func ABI() abi.ABI {
	return contractABI
}

// UpdatePricesCalldata encodes an updatePrices call that writes words for the
// maker, authorized by a 65-byte frame-signer signature.
func UpdatePricesCalldata(maker common.Address, words []*big.Int, signature []byte) ([]byte, error) {
	if len(words) == 0 {
		return nil, errors.New("oracle: price batch must hold at least one slot word")
	}
	if len(signature) != 65 {
		return nil, errors.New("oracle: signature must contain exactly 65 bytes")
	}
	return contractABI.Pack("updatePrices", maker, words, signature)
}

// SetPairMapCalldata encodes a setPairMap call that installs m as version
// m.Seq, authorized by a 65-byte frame-signer signature.
func SetPairMapCalldata(m PairMap, signature []byte) ([]byte, error) {
	if m.byPair == nil {
		return nil, errors.New("oracle: pair map is not initialized")
	}
	if len(signature) != 65 {
		return nil, errors.New("oracle: signature must contain exactly 65 bytes")
	}
	ids, locations := m.Encode()
	return contractABI.Pack("setPairMap", m.Maker, new(big.Int).SetUint64(m.Seq), ids, locations, signature)
}
