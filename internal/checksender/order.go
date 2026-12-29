package checksender

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
	taskv1 "github.com/TrueOpen/nexus/gen/trueopen/task/v1"
	"github.com/TrueOpen/nexus/internal/chaincli"
	"github.com/TrueOpen/nexus/internal/config"
	"github.com/TrueOpen/nexus/internal/eip712"
	"github.com/TrueOpen/nexus/internal/nodecontract"
	"github.com/TrueOpen/nexus/internal/payloadstore"
	"github.com/TrueOpen/nexus/internal/sdkauth"
	"github.com/TrueOpen/nexus/internal/signer"
)

const (
	randomMark = "{{random}}"
	seedMark   = "{{seed}}"

	signatureChainID    = 1
	requestExpiryBlocks = 20
	defaultTimeoutKey   = "default"
)

// template is a configured order with its input read.
type template struct {
	config.CheckOrderConfig
	input []byte
}

func newTemplate(o config.CheckOrderConfig, input []byte) (template, error) {
	if !bytes.Contains(input, []byte(randomMark)) && !bytes.Contains(input, []byte(seedMark)) {
		return template{}, fmt.Errorf("the input of model %s has neither %s nor %s: every check order needs an input of its own", o.ModelID, randomMark, seedMark)
	}
	if o.MediaType == "" {
		o.MediaType = "application/json"
	}
	return template{o, input}, nil
}

// fill returns the input of one order.
func (t template) fill() []byte {
	var raw [16]byte
	_, _ = rand.Read(raw[:]) // crypto/rand never fails
	in := bytes.ReplaceAll(t.input, []byte(randomMark), []byte(hex.EncodeToString(raw[:8])))
	// Below 2^53, so that a JSON number holds it exactly.
	return bytes.ReplaceAll(in, []byte(seedMark), []byte(strconv.FormatUint(binary.BigEndian.Uint64(raw[8:])>>11, 10)))
}

// generation is what the SDK sends when the user sets nothing: greedy for a model that makes a
// picture, a video or speech from its seed.
func (t template) generation() *taskv1.GenerationParamsV1 {
	temperature := uint32(1000)
	switch t.Type() {
	case sharedv1.TaskType_TASK_TYPE_IMAGE_GENERATION, sharedv1.TaskType_TASK_TYPE_VIDEO_GENERATION, sharedv1.TaskType_TASK_TYPE_SPEECH_GENERATION:
		temperature = 0
	}
	return &taskv1.GenerationParamsV1{
		GenerationParamsSchemaVersion: 1, MaxOutputTokens: t.MaxOutputTokens, MaxOutputDuration: t.MaxOutputTokens * 10,
		DecodingParams: &taskv1.DecodingParamsV1{TemperatureMilli: temperature, TopPPpm: 1_000_000, RepetitionPenaltyPpm: 1_000_000},
	}
}

// chainFacts is what an order states about the chain.
type chainFacts struct {
	chainID       string
	feeDenom      string
	height        uint64
	builderSet    chaincli.BuilderSet
	timeoutBucket uint64
	session       chaincli.SessionState
}

func atomic(v uint64) *sharedv1.Amount {
	return &sharedv1.Amount{AtomicUnits: strconv.FormatUint(v, 10)}
}

// signedOrder builds the next order of the session and the OpenTask header that carries it, both
// signed by the session's registered key.
func (t template) signedOrder(key sessionKey, f chainFacts, input []byte) (*nexusv1.OpenTaskHeader, error) {
	session, err := hex.DecodeString(f.session.SessionID)
	if err != nil {
		return nil, err
	}
	model, err := hex.DecodeString(t.ModelID)
	if err != nil {
		return nil, err
	}
	setHash, err := hex.DecodeString(f.builderSet.SetHash)
	if err != nil {
		return nil, err
	}
	inputHash := sha256.Sum256(input)
	order := &taskv1.TaskOrderV3{
		SchemaVersion: nodecontract.TaskOrderSchemaVersionV3, ChainId: f.chainID, UserAddress: f.session.Owner,
		SessionId: session, OrderSequence: f.session.NextExpectedSequence, ModelId: model, ProfileVersion: t.ProfileVersion,
		TaskType: t.Type(), InputHash: inputHash[:], InputSizeBytes: uint64(len(input)), InputBucket: 1, OutputBudgetBucket: 1,
		GenerationParams: t.generation(), PriceBid: atomic(t.PriceBid), MaxFee: atomic(t.MaxFee),
		AssignmentPriorityFee: atomic(0), TxFeeReserve: atomic(0),
		EarliestSubmitHeight: f.height, OrderExpireHeight: f.height + f.session.FrozenDispatch.GetMaxOrderLifetimeBlocks(),
		DeadlinePolicy:       &taskv1.DeadlinePolicyV1{LatencyClass: taskv1.DeadlineLatencyClass_DEADLINE_LATENCY_CLASS_STANDARD},
		TimeoutBucketVersion: f.timeoutBucket, SessionAnchorHeight: f.height,
		BuilderSetId: f.builderSet.BuilderSetID, BuilderSetHash: setHash,
		PayloadMode: taskv1.PayloadModeV1_PAYLOAD_MODE_V1_PLAINTEXT, InputKeyCommitment: make([]byte, 32),
	}
	digest, err := nodecontract.TaskOrderDigestV3(order, f.feeDenom, signatureChainID)
	if err != nil {
		return nil, err
	}
	signature, err := key.sign(digest)
	if err != nil {
		return nil, err
	}
	envelope, err := proto.Marshal(&taskv1.SignedOrderV2{
		Order: order, SignatureScheme: "eip712", UserSignature: signature, SignatureChainId: signatureChainID,
	})
	if err != nil {
		return nil, err
	}
	taskHash, err := nodecontract.TaskOrderHashV3(order)
	if err != nil {
		return nil, err
	}
	taskID, err := nodecontract.DeriveTaskIDFromRawSession(session, order.OrderSequence)
	if err != nil {
		return nil, err
	}
	header := &nexusv1.OpenTaskHeader{
		OrderEnvelope: envelope, PayloadRef: payloadstore.RefForHash(hex.EncodeToString(inputHash[:])),
		SessionId: "0x" + f.session.SessionID, OrderSequence: order.OrderSequence, UserAddress: order.UserAddress,
		InputSizeBytes: order.InputSizeBytes, InputHash: "0x" + hex.EncodeToString(inputHash[:]), InputMediaType: t.MediaType,
		IdempotencyKey: "admission-check-" + hex.EncodeToString(taskHash[:16]),
	}
	body, err := sdkauth.OpenTaskBody(taskHash, header.SessionId, header.OrderSequence, header.UserAddress,
		header.InputSizeBytes, header.InputHash, header.InputMediaType, header.IdempotencyKey)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, 32)
	_, _ = rand.Read(nonce)
	request := sdkauth.Envelope{
		RequestDomain: sdkauth.RequestDomain, ChainID: f.chainID, Method: "OpenTask", Endpoint: sdkauth.EndpointPrefix + "OpenTask",
		SessionID: header.SessionId, TaskID: "0x" + hex.EncodeToString(taskID[:]), RequestNonce: nonce,
		ExpiryHeightOrTime: int64(f.height + requestExpiryBlocks), BodyDigest: body[:], SignerAddress: order.UserAddress,
		SignatureChainID: signatureChainID,
	}
	if digest, err = sdkauth.RequestDigest(&request, body, [32]byte{}); err != nil {
		return nil, err
	}
	if signature, err = key.sign(digest); err != nil {
		return nil, err
	}
	header.RequestEnvelope = &nexusv1.SDKRequestEnvelopeV2{
		RequestDomain: request.RequestDomain, ChainId: request.ChainID, Method: request.Method, Endpoint: request.Endpoint,
		SessionId: request.SessionID, TaskId: request.TaskID, RequestNonce: nonce, ExpiryHeightOrTime: request.ExpiryHeightOrTime,
		BodyDigest: body[:], SignerAddress: request.SignerAddress, Signature: signature, SignatureChainId: signatureChainID,
	}
	return header, nil
}

// sessionKey signs as an Ethereum account.
type sessionKey struct {
	signer  signer.Signer
	address [20]byte
}

func newSessionKey(s signer.Signer) (sessionKey, error) {
	k := sessionKey{signer: s}
	probe := sha256.Sum256([]byte("session key address"))
	raw, err := s.SignDigest(probe)
	if err != nil {
		return k, err
	}
	for v := byte(27); v <= 28; v++ {
		if r, err := eip712.Recover(probe, append(bytes.Clone(raw), v)); err == nil && bytes.Equal(r.Compressed, s.PubKeyCompressed()) {
			k.address = r.Address
			return k, nil
		}
	}
	return k, fmt.Errorf("the session key does not recover from its signature")
}

// sign returns R || S || V.
func (k sessionKey) sign(digest [32]byte) ([]byte, error) {
	raw, err := k.signer.SignDigest(digest)
	if err != nil {
		return nil, err
	}
	for v := byte(27); v <= 28; v++ {
		full := append(bytes.Clone(raw), v)
		if r, err := eip712.Recover(digest, full); err == nil && r.Address == k.address {
			return full, nil
		}
	}
	return nil, fmt.Errorf("the session key does not recover from its signature")
}
