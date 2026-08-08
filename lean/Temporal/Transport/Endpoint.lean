import Std.Http.Data.URI

/-!
# Outbound channel configuration

An SDK client shares one gRPC channel across the remote services it calls.
This module is the pure boundary in front of that channel:

* endpoint parsing accepts the conventional `host[:port]` and
  `http(s)://host[:port]` transport shapes while applying strict numeric-port
  and host validation at the production boundary;
* per-call credential metadata is refined to legal visible-ASCII entries and
  is always redacted by ordinary rendering; and
* the relative RPC deadline is bounded by gRPC's eight-digit timeout wire
  representation.

DNS resolution, trust-anchor loading, TLS, socket ownership, and generated
service stubs are effectful adapter responsibilities.  They receive only the
refined values defined here.
-/

namespace Temporal.Transport

/-! ## Endpoint parsing -/

inductive Scheme where
  | http
  | https
deriving BEq, DecidableEq, Repr

namespace Scheme

def useTls : Scheme → Bool
  | .http => false
  | .https => true

def defaultPort : Scheme → UInt16
  | .http => 80
  | .https => 443

def text : Scheme → String
  | .http => "http"
  | .https => "https"

end Scheme

/--
An endpoint accepted by the production client.

An absent explicit port also represents the bare `host:` spelling accepted by
Java-style URI parsing, which observes the port as `-1` and emits only `host`.
The private constructor prevents paths, user information, queries, fragments,
unsupported schemes, or out-of-range ports from entering the connector.
-/
structure Endpoint where
  private mk ::
  scheme : Scheme
  host : Std.Http.URI.Host
  explicitPort : Option UInt16
deriving BEq, Repr

namespace Endpoint

def target (endpoint : Endpoint) : String :=
  let host := toString endpoint.host
  match endpoint.explicitPort with
  | none => host
  | some port => host ++ ":" ++ toString port

def effectivePort (endpoint : Endpoint) : UInt16 :=
  endpoint.explicitPort.getD endpoint.scheme.defaultPort

def useTls (endpoint : Endpoint) : Bool :=
  endpoint.scheme.useTls

def authority (endpoint : Endpoint) : String :=
  endpoint.target

/--
A stable, credential-free identity for the parsed transport endpoint.
Explicit and implicit default ports normalize to the same value, domain names
are already lowercase-normalized by `Std.Http.URI`, and IP literals use their
canonical parser representation.
-/
def canonicalIdentity (endpoint : Endpoint) : String :=
  endpoint.scheme.text ++ "://" ++ toString endpoint.host ++ ":" ++
    toString endpoint.effectivePort

def serverName (endpoint : Endpoint) : Option String :=
  match endpoint.host with
  | .name name => some name.val
  | .ipv4 address => some (toString address)
  | .ipv6 address => some (toString address)

/-- Endpoint construction makes the transport choice a function of the scheme. -/
theorem tls_iff_https (endpoint : Endpoint) :
    endpoint.useTls = true ↔ endpoint.scheme = .https := by
  constructor
  · intro usesTls
    cases scheme : endpoint.scheme with
    | http => simp [useTls, Scheme.useTls, scheme] at usesTls
    | https => rfl
  · intro https
    simp [useTls, Scheme.useTls, https]

/-- An omitted port has exactly the scheme's default effective port. -/
theorem omitted_port_uses_scheme_default
    (endpoint : Endpoint) (omitted : endpoint.explicitPort = none) :
    endpoint.effectivePort = endpoint.scheme.defaultPort := by
  simp [effectivePort, omitted]

end Endpoint

inductive EndpointError where
  | invalidUri
  | unsupportedScheme
  | missingAuthority
  | userInfoNotAllowed
  | queryNotAllowed
  | fragmentNotAllowed
  | pathNotAllowed
deriving BEq, DecidableEq, Repr

def normalizeAddress (address : String) : String :=
  if address.contains "://" then address else "http://" ++ address

private def parseScheme (normalized : String) : Except EndpointError Scheme :=
  if normalized.startsWith "http://" then
    .ok .http
  else if normalized.startsWith "https://" then
    .ok .https
  else
    .error .unsupportedScheme

private def explicitPort : Std.Http.URI.Port → Option UInt16
  | .omitted | .empty => none
  | .value port => some port

/--
Parse an outbound endpoint using the SDK's scheme/path policy: a missing
scheme means `http`, only lower-case `http`/`https` are accepted, and the path
may only be empty or `/`.

`Std.Http.URI` deliberately applies strict host and UInt16 port validation, so
malformed hosts and out-of-range ports never reach the connector.
-/
def parseEndpoint (address : String) : Except EndpointError Endpoint := do
  let normalized := normalizeAddress address
  let uri ← match Std.Http.URI.parse? normalized with
    | some uri => pure uri
    | none => .error .invalidUri
  -- Only the exact lower-case scheme spellings are accepted.
  let scheme ← parseScheme normalized
  let authority ← match uri.authority with
    | some authority => pure authority
    | none => .error .missingAuthority
  if authority.userInfo.isSome then
    .error .userInfoNotAllowed
  -- `URI.Query` cannot distinguish no query from a trailing bare `?`.
  -- Both nonempty and empty query components are rejected.
  if normalized.contains "?" then
    .error .queryNotAllowed
  if uri.fragment.isSome then
    .error .fragmentNotAllowed
  let path := toString uri.path
  if path != "" && path != "/" then
    .error .pathNotAllowed
  pure (.mk scheme authority.host (explicitPort authority.port))

/-! ## Per-call credentials and relative deadlines -/

def isVisibleAsciiMetadataValue (value : String) : Bool :=
  !value.isEmpty && value.toList.all fun character =>
    0x20 <= character.toNat && character.toNat <= 0x7e

/-- A legal lower-case gRPC metadata key with no uppercase or control bytes. -/
def isMetadataKeyName (name : String) : Bool :=
  !name.isEmpty && name.toList.all fun character =>
    character.isLower || character.isDigit ||
      character == '-' || character == '_' || character == '.'

/--
One refined credential metadata entry whose value's only ordinary rendering is
redacted.  Plaintext access is intentionally named and limited to the gRPC
call boundary.
-/
structure CredentialEntry where
  private mk ::
  name : String
  private secret : String
  private validName : isMetadataKeyName name = true
  private validValue : isVisibleAsciiMetadataValue secret = true
deriving DecidableEq

namespace CredentialEntry

def of? (name value : String) : Option CredentialEntry :=
  if validName : isMetadataKeyName name = true then
    if validValue : isVisibleAsciiMetadataValue value = true then
      some (.mk name value validName validValue)
    else
      none
  else
    none

/-- Explicit plaintext access for constructing call metadata. -/
def exposeValue (entry : CredentialEntry) : String :=
  entry.secret

theorem visible_ascii (entry : CredentialEntry) :
    isVisibleAsciiMetadataValue entry.exposeValue = true :=
  entry.validValue

theorem lowercase_name (entry : CredentialEntry) :
    isMetadataKeyName entry.name = true :=
  entry.validName

instance : BEq CredentialEntry where
  beq left right := left.name == right.name && left.secret == right.secret

instance : Repr CredentialEntry where
  reprPrec entry _ := Std.Format.text s!"{entry.name}: [REDACTED]"

instance : ToString CredentialEntry where
  toString entry := s!"{entry.name}: [REDACTED]"

end CredentialEntry

/--
Caller-supplied per-call credentials.  The transport invokes `fresh` once per
call so rotating providers can supply current material; every entry is a
refined `CredentialEntry`, so no unchecked or renderable secret text crosses
the call boundary.  `anonymous` sends no credential metadata.
-/
structure CallCredentials where
  private mk ::
  fresh : IO (Array CredentialEntry)

namespace CallCredentials

/-- Credentials that attach no metadata. -/
def anonymous : CallCredentials :=
  .mk (pure #[])

/-- Fixed credential entries attached to every call. -/
def ofEntries (entries : Array CredentialEntry) : CallCredentials :=
  .mk (pure entries)

/-- Per-call provider; invoked freshly for each transport invocation. -/
def ofProvider (provider : IO (Array CredentialEntry)) : CallCredentials :=
  .mk provider

instance : Repr CallCredentials where
  reprPrec _ _ := Std.Format.text "[REDACTED]"

instance : ToString CallCredentials where
  toString _ := "[REDACTED]"

end CallCredentials

def maxGrpcTimeoutSeconds : Nat := 99_999_999

def isValidDeadlineSeconds (seconds : Nat) : Bool :=
  0 < seconds && seconds <= maxGrpcTimeoutSeconds

/--
A positive relative deadline that fits the gRPC timeout header's eight-digit
seconds form.  It is applied when each call starts, never when a stub is built.
-/
structure RpcDeadline where
  private mk ::
  seconds : Nat
  private valid : isValidDeadlineSeconds seconds = true
deriving BEq, DecidableEq, Repr

namespace RpcDeadline

def ofSeconds? (seconds : Nat) : Option RpcDeadline :=
  if valid : isValidDeadlineSeconds seconds = true then
    some (.mk seconds valid)
  else
    none

def default : RpcDeadline :=
  .mk 10 (by decide)

def grpcTimeoutValue (deadline : RpcDeadline) : String :=
  toString deadline.seconds ++ "S"

theorem positive (deadline : RpcDeadline) : 0 < deadline.seconds := by
  have valid :
      0 < deadline.seconds ∧
        deadline.seconds <= maxGrpcTimeoutSeconds := by
    simpa only [isValidDeadlineSeconds, Bool.and_eq_true, decide_eq_true_eq]
      using deadline.valid
  exact valid.1

theorem bounded (deadline : RpcDeadline) :
    deadline.seconds <= maxGrpcTimeoutSeconds := by
  have valid :
      0 < deadline.seconds ∧
        deadline.seconds <= maxGrpcTimeoutSeconds := by
    simpa only [isValidDeadlineSeconds, Bool.and_eq_true, decide_eq_true_eq]
      using deadline.valid
  exact valid.2

end RpcDeadline

/--
Default cap for one encoded request or decoded response message, matching the
conservative gRPC transport default of four mebibytes.
-/
def defaultMaxMessageBytes : Nat := 4 * 1024 * 1024

/--
Refined settings handed to the single shared outbound-channel owner.  The
default is a fresh ten-second relative deadline for each RPC, anonymous
credentials, and the transport's conservative message-size caps.
-/
structure Configuration where
  endpoint : Endpoint
  credentials : CallCredentials := .anonymous
  deadline : RpcDeadline := .default
  /-- Maximum uncompressed bytes accepted for one outbound request message. -/
  maxSendMessageBytes : Nat := defaultMaxMessageBytes
  /-- Maximum bytes accepted for one inbound response message. -/
  maxReceiveMessageBytes : Nat := defaultMaxMessageBytes
deriving Repr

end Temporal.Transport
