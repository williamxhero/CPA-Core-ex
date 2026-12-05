package executor

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/client/grokbuild"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func (e *CodexExecutor) ExecuteStream(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (_ *cliproxyexecutor.StreamResult, err error) {
	ctx = helps.EnsureSessionContext(ctx, opts, req.Payload)
	ctx = helps.WithCodexCommentaryPolicy(ctx, e.cfg)
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: http.StatusBadRequest, msg: "streaming not supported for /responses/compact"}
	}
	if isCodexOpenAIImageRequest(opts) {
		if errExpand := helps.ExpandRecognizedResponsesCompactionCapsules(&req, &opts); errExpand != nil {
			return nil, statusErr{code: http.StatusBadRequest, msg: errExpand.Error()}
		}
		return e.executeOpenAIImageStream(ctx, auth, req, opts)
	}
	baseModel := thinking.ParseSuffix(req.Model).ModelName
	isCompat, errExpand := e.expandCodexResponsesCompaction(auth, &req, &opts, baseModel)
	if errExpand != nil {
		return nil, statusErr{code: http.StatusBadRequest, msg: errExpand.Error()}
	}
	if e.shouldCompactCompatResponsesTrigger(isCompat, req, opts) {
		return e.executeCodexResponsesCompactionStream(ctx, auth, req, opts)
	}
	if errPrev := rejectSyntheticCompactionPreviousResponseID(ctx, req.Payload); errPrev != nil {
		return nil, errPrev
	}

	apiKey, baseURL := codexCredsForRequest(ctx, auth, opts.Headers)
	if errSIWC := ensureCodexSIWCCredentialsForRequest(ctx, auth, apiKey, opts.Headers); errSIWC != nil {
		return nil, errSIWC
	}
	if baseURL == "" {
		baseURL = "https://chatgpt.com/backend-api/codex"
	}

	reporter := helps.NewExecutorUsageReporter(ctx, e, baseModel, auth)
	defer reporter.TrackFailure(ctx, &err)

	from := opts.SourceFormat
	responseFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
	preserveNativeOutput := helps.IsNativeCodexRequest(req.Payload, opts)
	isGrokClient := grokbuild.IsGrokClientContext(ctx, opts.Headers)
	to := sdktranslator.FromString("codex")
	originalPayloadSource := req.Payload
	if len(opts.OriginalRequest) > 0 {
		originalPayloadSource = opts.OriginalRequest
	}
	originalPayload := originalPayloadSource
	targetModel := resolveResponsesSignatureTargetModel(baseModel, req, opts)
	originalTranslated, body, updatesChanged, err := translateCodexRequestPairWithUpdateIntentContext(ctx, from, to, targetModel, originalPayload, req.Payload, true, isCompat)
	if err != nil {
		return nil, err
	}
	originalTranslated = helps.SetStringIfDifferent(originalTranslated, "model", baseModel)
	doc := ojson.NewDoc(body)
	if shouldPreserveFullCodexOpenAIInclude(ctx, auth, baseURL, opts.Headers) {
		originalTranslated = helps.PreserveCodexOpenAIResponsesInclude(originalTranslated, originalPayload, from)
		helps.PreserveCodexOpenAIResponsesIncludeDoc(doc, req.Payload, from)
	}
	normalizeCodexOutputBudgetDoc(doc)
	helps.SetStringIfDifferentDoc(doc, "model", baseModel)

	if err = helps.ApplyRequestThinkingDoc(doc, req, opts, from.String(), to.String(), e.Identifier(), updatesChanged); err != nil {
		return nil, err
	}

	ctx = helps.WithPayloadFinalizer(ctx, helps.NewPayloadFinalizer(e.cfg, e.Identifier(), baseModel, to.String(), "", originalTranslated, req, opts, auth))
	_ = doc.Delete("previous_response_id")
	_ = doc.Delete("generate")
	_ = doc.Delete("prompt_cache_retention")
	_ = doc.Delete("safety_identifier")
	reasoningSummaryDelivery := doc.Get("stream_options.reasoning_summary_delivery")
	hasReasoningSummaryDelivery := reasoningSummaryDelivery.Exists()
	var reasoningSummaryDeliveryVal any
	if hasReasoningSummaryDelivery {
		reasoningSummaryDeliveryVal = reasoningSummaryDelivery.Value()
	}
	_ = doc.Delete("stream_options")
	if hasReasoningSummaryDelivery {
		_ = doc.Set("stream_options.reasoning_summary_delivery", reasoningSummaryDeliveryVal)
	}
	helps.SetStringIfDifferentDoc(doc, "model", baseModel)
	useSIWC := codexUseSIWCForRequest(ctx, auth, opts.Headers)
	instructionsResult := ojson.GetBytesNoCopy(req.Payload, "instructions")
	hasExplicitInstructions := instructionsResult.Exists() && strings.TrimSpace(instructionsResult.String()) != ""
	ensureWebSearchToolForHistoryDoc(doc, opts.Headers)
	if !useSIWC {
		normalizeCodexInstructionsDoc(doc, preserveNativeOutput)
		if e.cfg == nil || e.cfg.DisableImageGeneration == config.DisableImageGenerationOff {
			checkModel := req.Model
			if strings.TrimSpace(checkModel) == "" {
				checkModel = baseModel
			}
			ensureImageGenerationToolDoc(doc, checkModel, auth, opts.Headers)
			if !codexAuthUsesAPIKey(auth) {
				normalizeCodexImageGenerationToolsDoc(doc)
			}
		}
	} else {
		applyCodexSIWCRequestBodyRulesDoc(doc, hasExplicitInstructions, cliproxyexecutor.Options{KeepTopLevelEffort: thinking.HasThinkingSuffix(req.Model)})
	}
	normalizeCodexParallelToolCallsDoc(doc, opts.Headers)
	helps.NormalizeCodexToolSchemasDoc(doc)
	optimizeMultiAgentV2 := helps.OptimizeCodexMultiAgentV2RequestForAuthDoc(doc, ctx, opts.Headers, e.cfg, auth, isCompat)
	replayScope, _, errReplay := applyCodexReasoningReplayCacheRequiredDoc(ctx, from, req, opts, doc)
	if errReplay != nil {
		return nil, errReplay
	}
	sanitizeOpenAIResponsesReasoningEncryptedContentWithCompatModelAndBaseURLDoc(ctx, "codex executor", doc, isCompat, targetModel, baseURL)

	sessionInstructions, errSession := helps.PrepareCodexSessionInstructions(ctx, doc, req, opts, nil, nil, codexCompactionSummaryFromContext(ctx))
	if errSession != nil {
		return nil, errSession
	}
	url := helps.AppendInferencePath(baseURL, "/responses")
	httpReq, upstreamBody, err := e.cacheHelperDoc(ctx, from, url, req, doc, auth, opts.Headers)
	if err != nil {
		return nil, err
	}
	if errFinal := sessionInstructions.CheckFinal(upstreamBody); errFinal != nil {
		return nil, errFinal
	}
	body = upstreamBody
	cliproxyauth.ObservePilotReplayPayload(ctx, upstreamBody)
	upstreamModel := strings.TrimSpace(doc.Get("model").String())
	if upstreamModel != "" && upstreamModel != baseModel {
		reporter.SetUpstreamModel(upstreamModel)
	}
	reporter.SetTranslatedReasoningEffort(upstreamBody, to.String())
	prepareHeaders := func(request *http.Request) {
		applyCodexHeaders(request, auth, apiKey, true, e.cfg, opts.Headers)
		applyCodexRoutingHint(ctx, request.Header, auth, upstreamModel, upstreamBody, opts.Headers)
		applyModelHeaderOverrides(request.Header, upstreamModel)
		alignCodexContentEncoding(request)
	}
	prepareHeaders(httpReq)
	if errValidate := helps.ValidateCodexHostedImageGenerationDoc(doc, httpReq.Header, e.cfg, !useSIWC && !codexAuthUsesAPIKey(auth)); errValidate != nil {
		return nil, errValidate
	}
	pilot := cliproxyauth.PersistentRetryPilot(ctx)
	if !pilot {
		var authID, authLabel, authType, authValue string
		if auth != nil {
			authID = auth.ID
			authLabel = auth.Label
			authType, authValue = auth.AccountInfo()
		}
		helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
			URL:       url,
			Method:    http.MethodPost,
			Headers:   httpReq.Header.Clone(),
			Body:      sessionInstructions.LogBody(upstreamBody),
			Provider:  e.Identifier(),
			AuthID:    authID,
			AuthLabel: authLabel,
			AuthType:  authType,
			AuthValue: authValue,
		})
	}

	recordError := func(err error) {
		if !pilot {
			helps.RecordAPIResponseError(ctx, e.cfg, err)
		}
	}
	clearRejectedReplay := func(status int, body []byte) error {
		errClear := clearCodexReasoningReplayOnInvalidSignature(ctx, replayScope, status, body)
		if errClear != nil && pilot {
			return cliproxyauth.NewRequestScopedError("Could not invalidate the rejected continuation state.", http.StatusBadGateway)
		}
		return errClear
	}
	closeBody := func(body io.Closer) {
		if errClose := body.Close(); errClose != nil {
			// The close error can echo upstream bytes. Report the failure
			// without that text for every model.
			helps.LogWithRequestID(ctx).Error("Codex response body close failed")
		}
	}
	httpClient := helps.NewUtlsHTTPClient(ctx, e.cfg, auth, 0)
	httpClient = reporter.TrackHTTPClientRoundTripOnly(httpClient)
	buffering := e.cfg != nil && e.cfg.Codex.StreamBootstrapBuffering
	// Count raw startup lines even when the translator emits nothing for them.
	pilotStartup := pilot
	pilotLines, pilotBytes := 0, 0
	startupLimit := func() error {
		return &cliproxyauth.Error{Code: "stream_recovery_buffer_limit", Message: "stream startup exceeded buffering limit", HTTPStatus: http.StatusInsufficientStorage}
	}
	var bootstrapTimeout time.Duration
	var bootstrapStart time.Time
	if buffering && !pilot {
		bootstrapTimeout = e.cfg.Codex.StreamBootstrapTimeoutDuration()
	}
	// Start the bootstrap clock at response headers, before decoding may read body bytes.
	responseReady := func(response *http.Response) {
		if buffering && response.StatusCode >= 200 && response.StatusCode < 300 {
			bootstrapStart = nowCodexBootstrap()
		}
	}
	httpResp, err := doCodexRequest(httpClient, httpReq, upstreamBody, prepareHeaders, responseReady)
	if err != nil {
		recordError(err)
		if pilot && ctx.Err() == nil && cliproxyexecutor.BusinessUpstreamAttempted(ctx) && !cliproxyexecutor.IsInferenceAdmissionError(err) && !cliproxyauth.IsPilotBusinessSendDenied(err) {
			return nil, codexPilotTransportFailure(err)
		}
		return nil, err
	}
	if !pilot {
		helps.RecordAPIResponseMetadata(ctx, e.cfg, httpResp.StatusCode, httpResp.Header.Clone())
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		data, readErr := io.ReadAll(httpResp.Body)
		closeBody(httpResp.Body)
		if !pilot {
			helps.AppendAPIResponseChunk(ctx, e.cfg, data)
		}
		if readErr != nil {
			recordError(readErr)
			if pilot && ctx.Err() == nil {
				return nil, codexPilotTransportFailure(readErr)
			}
			return nil, readErr
		}
		if errClearReplay := clearRejectedReplay(httpResp.StatusCode, data); errClearReplay != nil {
			return nil, errClearReplay
		}
		// Status only. The body can echo upstream secrets, for every model.
		helps.LogWithRequestID(ctx).Debugf("request error, error status: %d", httpResp.StatusCode)
		businessErr := e.codexHTTPBusinessError(ctx, auth, httpResp, data, upstreamBody, baseModel)
		return nil, codexPilotFailureFacts(ctx, businessErr, httpResp.Header, nil, data, data, httpResp.StatusCode)
	}

	bufferedFrames := 0
	bufferedBytes := 0
	budgetExhausted := false
	exhaustedReason := ""

	scanner := helps.NewCodexSSEScanner(ctx, httpResp.Body, 52_428_800) // 50MB
	scanner.SetOnLine(func(rawLine []byte) {
		if !pilot {
			helps.AppendAPIResponseChunk(ctx, e.cfg, rawLine)
		}
		if pilotStartup {
			pilotLines++
			pilotBytes += len(rawLine)
		}
	})
	pilotCapReached := func() bool {
		return pilotStartup && (pilotLines > codexBootstrapMaxBufferedFrames || pilotBytes > codexBootstrapMaxBufferedBytes)
	}
	if buffering || pilot {
		scanner.SetBudgetChecker(func(line []byte, heldLines, heldBytes int) bool {
			if pilotCapReached() {
				return true
			}
			if !buffering {
				return false
			}
			timeSinceStart := nowCodexBootstrap().Sub(bootstrapStart)
			if bootstrapTimeout > 0 && timeSinceStart >= bootstrapTimeout {
				budgetExhausted = true
				exhaustedReason = "time budget"
				return true
			}
			if bufferedFrames+heldLines >= codexBootstrapMaxBufferedFrames {
				budgetExhausted = true
				exhaustedReason = "frame budget"
				return true
			}
			if bufferedBytes+heldBytes >= codexBootstrapMaxBufferedBytes {
				budgetExhausted = true
				exhaustedReason = "byte budget"
				return true
			}
			return false
		})
	}
	claudeInputTokens := helps.NewClaudeInputTokenState(from, to, responseFormat, originalPayload)
	var param any
	outputItemsByIndex := make(map[int64][]byte)
	var outputItemsFallback [][]byte

	var bufferedChunks [][]byte
	var initialChunks [][]byte
	streamStarted := false
	immediateTerminal := false
	immediateIncomplete := false
	// bootstrapTerminalErr holds a non-overload terminal failure seen while buffering. It is
	// delivered as an in-stream chunk after the buffered handshake so downstream behaviour stays
	// identical to the unbuffered path instead of silently turning into a credential failover.
	var bootstrapTerminalErr error
	var bootstrapTimedOut atomic.Bool
	var bootstrapTimeoutTimer *time.Timer

	closeBootstrapBody := func() { closeBody(httpResp.Body) }
	if buffering && bootstrapTimeout > 0 {
		bootstrapTimeoutTimer = time.AfterFunc(bootstrapTimeout, func() {
			bootstrapTimedOut.Store(true)
			closeBootstrapBody()
		})
	}
	stopBootstrapTimeout := func() {
		if bootstrapTimeoutTimer != nil {
			bootstrapTimeoutTimer.Stop()
			bootstrapTimeoutTimer = nil
		}
	}
	defer stopBootstrapTimeout()

	sawOutputDelta := false
	if buffering {
		for scanner.Scan() {
			if pilotCapReached() {
				closeBootstrapBody()
				return nil, startupLimit()
			}
			if bootstrapTimedOut.Load() {
				closeBootstrapBody()
				errTimeout := newCodexBootstrapTimeoutError()
				helps.RecordAPIResponseError(ctx, e.cfg, errTimeout)
				reporter.PublishFailure(ctx, errTimeout)
				return nil, errTimeout
			}
			line := scanner.Bytes()
			if bootstrapTimeout > 0 && nowCodexBootstrap().Sub(bootstrapStart) >= bootstrapTimeout {
				closeBootstrapBody()
				errTimeout := newCodexBootstrapTimeoutError()
				helps.RecordAPIResponseError(ctx, e.cfg, errTimeout)
				reporter.PublishFailure(ctx, errTimeout)
				return nil, errTimeout
			}
			if budgetExhausted {
				if pilot {
					closeBootstrapBody()
					return nil, startupLimit()
				}
				helps.LogWithRequestID(ctx).Debugf("codex executor: bootstrap %s exhausted after %d lines / %d bytes / %v, releasing stream without overload probing", exhaustedReason, bufferedFrames, bufferedBytes, nowCodexBootstrap().Sub(bootstrapStart))
				initialChunks = nil
				streamStarted = true
				break
			}
			var translatedLine []byte
			isHandshake := false
			terminalSuccess := false

			if transformed, ok := grokbuild.TransformKeepaliveSSELine(line, isGrokClient); ok {
				translatedLine = transformed
				isHandshake = true
			} else if bytes.HasPrefix(line, dataTag) {
				data := bytes.TrimSpace(line[5:])
				data = helps.RestoreCodexMultiAgentV2Response(data, optimizeMultiAgentV2)
				observeCodexTokenEvent(reporter, data)
				translatedLine = append([]byte("data: "), data...)
				eventType := ojson.GetBytesNoCopy(data, "type").String()
				if streamErr, terminalBody, ok := codexTerminalFailureErrWithCooling(data, e.modelLevelCooling()); ok {
					if pilot {
						streamErr = codexPilotFailureFacts(ctx, streamErr, httpResp.Header, parseCodexWebsocketErrorHeaders(data), terminalBody, line[5:], 0)
					}
					closeBootstrapBody()
					if errClearReplay := clearRejectedReplay(streamErr.StatusCode(), terminalBody); errClearReplay != nil {
						recordError(errClearReplay)
						reporter.PublishFailure(ctx, errClearReplay)
						return nil, errClearReplay
					}
					recordError(streamErr)
					reporter.PublishFailure(ctx, streamErr)
					if pilot {
						return nil, streamErr
					}
					overloadFailover := isCodexOverloadBootstrapFailure(terminalBody)
					billingQuotaFailover := isCodexBillingQuotaError(terminalBody)
					if overloadFailover || billingQuotaFailover {
						timeSinceStart := nowCodexBootstrap().Sub(bootstrapStart)
						timeoutReached := bootstrapTimeout > 0 && timeSinceStart >= bootstrapTimeout
						if !timeoutReached || clienterror.IsHiddenClientRetry(string(terminalBody)) {
							// Transient capacity or structured billing quota rejection smuggled into
							// an HTTP 200 stream. Fail the attempt before the downstream headers are
							// committed so the conductor can transparently retry on another credential,
							// and report the status the upstream refused to put on the wire.
							if billingQuotaFailover {
								helps.LogWithRequestID(ctx).Debugf("codex executor: bootstrap billing quota rejection after %d buffered lines, failing over", bufferedFrames)
								return nil, streamErr
							}
							helps.LogWithRequestID(ctx).Debugf("codex executor: bootstrap overload rejection after %d buffered lines, failing over", bufferedFrames)
							if streamErr.StatusCode() == http.StatusTooManyRequests && streamErr.RetryAfter() != nil {
								return nil, streamErr
							}
							return nil, newCodexBootstrapOverloadErrWithRetryAfter(terminalBody, streamErr.RetryAfter())
						}
						helps.LogWithRequestID(ctx).Debugf("codex executor: bootstrap overload rejection after %d lines / %v, time budget exhausted; delivering in-stream", bufferedFrames, timeSinceStart)
					}
					bootstrapTerminalErr = streamErr
					break
				}
				if helps.HasMeaningfulCodexOutputDelta(data) {
					sawOutputDelta = true
					stopBootstrapTimeout()
				}
				if helps.IsCodexTerminalEmptyIncomplete(data, len(outputItemsByIndex)+len(outputItemsFallback), sawOutputDelta) {
					closeBootstrapBody()
					streamErr := newCodexEmptyIncompleteStreamError()
					recordError(streamErr)
					reporter.PublishFailure(ctx, streamErr)
					// Not an overload rejection, so it keeps its in-stream delivery: flush what is
					// held and hand the error downstream, matching the websocket executor and the
					// contract that only overload and rate-limit rejections fail the attempt over.
					// The conductor commits a stream once it has seen a payload, so this only takes
					// effect for downstream formats that render the held frames into a chunk.
					if pilot {
						return nil, codexPilotTransportFailure(streamErr)
					}
					bootstrapTerminalErr = streamErr
					break
				}
				if isCodexBootstrapBufferableEvent(eventType, data) {
					isHandshake = true
				} else if pilotStartup {
					cliproxyauth.ObservePilotCodexOutput(ctx, eventType, data)
				}
				switch eventType {
				case "response.output_item.done":
					collectCodexOutputItemDone(data, outputItemsByIndex, &outputItemsFallback)
				case "response.completed", "response.incomplete", "response.done":
					terminalSuccess = true
					stopBootstrapTimeout()
					immediateIncomplete = eventType == "response.incomplete"
					data = normalizeCodexWebsocketCompletion(data)
					if detail, ok := helps.ParseCodexUsageWithOutputItems(data, outputItemsByIndex, outputItemsFallback); ok {
						reporter.Publish(ctx, detail)
					} else {
						reporter.EnsurePublished(ctx)
					}
					publishCodexImageToolUsageWithOutputItems(ctx, reporter, body, data, outputItemsByIndex, outputItemsFallback)
					if !preserveNativeOutput {
						data = patchCodexCompletedOutput(data, outputItemsByIndex, outputItemsFallback)
					}
					if eventType == "response.completed" || eventType == "response.done" {
						cacheCodexReasoningReplayFromCompleted(replayScope, data)
					}
					translatedLine = append([]byte("data: "), data...)
				}
			} else {
				// Lines that are not data: frames - SSE comments, event:, id:, retry: and the blank
				// separator - carry no event to check against the allow-list, so they are held with
				// the frame they belong to. They spend the same budgets.
				// Non-data lines also need owned storage before translation can retain them.
				translatedLine = bytes.Clone(line)
				isHandshake = true
			}

			chunks := helps.TranslateStreamWithClaudeInputTokens(ctx, to, responseFormat, req.Model, originalPayload, body, translatedLine, &param, claudeInputTokens)
			if isHandshake && !terminalSuccess {
				rawLineCount := scanner.RawLines()
				frameBytes := scanner.RawBytes()
				for i := range chunks {
					frameBytes += len(chunks[i])
				}
				timeSinceStart := nowCodexBootstrap().Sub(bootstrapStart)
				timeoutReached := bootstrapTimeout > 0 && timeSinceStart >= bootstrapTimeout
				totalFrames := bufferedFrames + scanner.HeldLines() + rawLineCount
				totalBytes := bufferedBytes + scanner.HeldBytes() + frameBytes
				if !timeoutReached && totalFrames <= codexBootstrapMaxBufferedFrames && totalBytes <= codexBootstrapMaxBufferedBytes {
					bufferedFrames += rawLineCount
					bufferedBytes += frameBytes
					bufferedChunks = append(bufferedChunks, chunks...)
					continue
				}
				exhausted := "frame budget"
				if timeoutReached {
					exhausted = "time budget"
				} else if totalFrames > codexBootstrapMaxBufferedFrames {
					exhausted = "frame budget"
				} else {
					exhausted = "byte budget"
				}
				if pilot {
					closeBootstrapBody()
					return nil, startupLimit()
				}
				helps.LogWithRequestID(ctx).Debugf("codex executor: bootstrap %s exhausted after %d lines / %d bytes / %v, releasing stream without overload probing", exhausted, bufferedFrames, bufferedBytes, timeSinceStart)
			}

			if !isHandshake || terminalSuccess {
				pilotStartup = false
			}
			initialChunks = chunks
			streamStarted = true
			if terminalSuccess {
				immediateTerminal = true
			}
			break
		}
		if !pilotStartup {
			scanner.SetBudgetChecker(nil)
		}

		if !streamStarted && bootstrapTerminalErr == nil {
			closeBootstrapBody()
			if bootstrapTimedOut.Load() {
				errTimeout := newCodexBootstrapTimeoutError()
				helps.RecordAPIResponseError(ctx, e.cfg, errTimeout)
				reporter.PublishFailure(ctx, errTimeout)
				return nil, errTimeout
			}
			if errScan := scanner.Err(); errScan != nil {
				// A cancelled downstream request must not be recorded as an upstream failure or
				// penalise the credential; mirror the unbuffered goroutine's guard.
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				recordError(errScan)
				reporter.PublishFailure(ctx, errScan)
				if pilot {
					return nil, codexPilotTransportFailure(errScan)
				}
				return nil, errScan
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if pilot {
				return nil, codexPilotTransportFailure(newCodexIncompleteStreamError())
			}
			if len(bufferedChunks) == 0 && len(initialChunks) == 0 {
				emptyErr := statusErr{code: http.StatusBadGateway, msg: "upstream stream closed before first payload"}
				helps.RecordAPIResponseError(ctx, e.cfg, emptyErr)
				reporter.PublishFailure(ctx, emptyErr)
				closedCh := make(chan cliproxyexecutor.StreamChunk)
				close(closedCh)
				return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: closedCh}, nil
			}
			streamErr := newCodexIncompleteStreamError()
			helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
			reporter.PublishFailure(ctx, streamErr)
			return nil, streamErr
		}
	}

	chanCapacity := len(bufferedChunks) + len(initialChunks)
	if bootstrapTerminalErr != nil || (immediateIncomplete && len(initialChunks) == 0) {
		chanCapacity++
	}
	out := make(chan cliproxyexecutor.StreamChunk, chanCapacity)
	for _, chunk := range bufferedChunks {
		out <- cliproxyexecutor.StreamChunk{Payload: chunk}
	}
	for _, chunk := range initialChunks {
		out <- cliproxyexecutor.StreamChunk{Payload: chunk, Incomplete: immediateIncomplete}
	}
	if immediateIncomplete && len(initialChunks) == 0 {
		out <- cliproxyexecutor.StreamChunk{Incomplete: true}
	}
	if bootstrapTerminalErr != nil {
		// Buffered handshake payloads are flushed first so the conductor observes a committed
		// stream and delivers this failure in-stream, exactly as the unbuffered path would.
		out <- cliproxyexecutor.StreamChunk{Err: bootstrapTerminalErr}
		close(out)
		return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
	}
	if immediateTerminal {
		closeBootstrapBody()
		close(out)
		return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
	}

	emittedCount := 0
	for _, chunk := range bufferedChunks {
		if len(chunk) > 0 {
			emittedCount++
		}
	}
	for _, chunk := range initialChunks {
		if len(chunk) > 0 {
			emittedCount++
		}
	}
	go func() {
		defer close(out)
		defer closeBody(httpResp.Body)
		for scanner.Scan() {
			if pilotCapReached() {
				errLimit := startupLimit()
				reporter.PublishFailure(ctx, errLimit)
				select {
				case out <- cliproxyexecutor.StreamChunk{Err: errLimit}:
				case <-ctx.Done():
				}
				return
			}
			line := scanner.Bytes()
			var translatedLine []byte
			terminalSuccess := false
			isIncompleteEvent := false

			if transformed, ok := grokbuild.TransformKeepaliveSSELine(line, isGrokClient); ok {
				translatedLine = transformed
			} else if bytes.HasPrefix(line, dataTag) {
				data := bytes.TrimSpace(line[5:])
				data = helps.RestoreCodexMultiAgentV2Response(data, optimizeMultiAgentV2)
				observeCodexTokenEvent(reporter, data)
				translatedLine = append([]byte("data: "), data...)
				eventType := ojson.GetBytesNoCopy(data, "type").String()
				if streamErr, terminalBody, ok := codexTerminalFailureErrWithCooling(data, e.modelLevelCooling()); ok {
					if pilot {
						streamErr = codexPilotFailureFacts(ctx, streamErr, httpResp.Header, parseCodexWebsocketErrorHeaders(data), terminalBody, line[5:], 0)
					}
					if errClearReplay := clearRejectedReplay(streamErr.StatusCode(), terminalBody); errClearReplay != nil {
						recordError(errClearReplay)
						reporter.PublishFailure(ctx, errClearReplay)
						select {
						case out <- cliproxyexecutor.StreamChunk{Err: errClearReplay}:
						case <-ctx.Done():
						}
						return
					}
					recordError(streamErr)
					reporter.PublishFailure(ctx, streamErr)
					select {
					case out <- cliproxyexecutor.StreamChunk{Err: streamErr}:
					case <-ctx.Done():
					}
					return
				}
				if pilotStartup && !isCodexBootstrapBufferableEvent(eventType, data) {
					pilotStartup = false
					scanner.SetBudgetChecker(nil)
					// The Chat translator can drop events for upstream tool execution.
					cliproxyauth.ObservePilotCodexOutput(ctx, eventType, data)
				}
				if helps.HasMeaningfulCodexOutputDelta(data) {
					sawOutputDelta = true
				}
				if helps.IsCodexTerminalEmptyIncomplete(data, len(outputItemsByIndex)+len(outputItemsFallback), sawOutputDelta) {
					var streamErr error = newCodexEmptyIncompleteStreamError()
					if pilot {
						streamErr = codexPilotTransportFailure(streamErr)
					}
					recordError(streamErr)
					reporter.PublishFailure(ctx, streamErr)
					select {
					case out <- cliproxyexecutor.StreamChunk{Err: streamErr}:
					case <-ctx.Done():
					}
					return
				}
				switch eventType {
				case "response.output_item.done":
					collectCodexOutputItemDone(data, outputItemsByIndex, &outputItemsFallback)
				case "response.completed", "response.incomplete", "response.done":
					terminalSuccess = true
					isIncompleteEvent = eventType == "response.incomplete"
					data = normalizeCodexWebsocketCompletion(data)
					if detail, ok := helps.ParseCodexUsageWithOutputItems(data, outputItemsByIndex, outputItemsFallback); ok {
						reporter.Publish(ctx, detail)
					} else {
						reporter.EnsurePublished(ctx)
					}
					publishCodexImageToolUsageWithOutputItems(ctx, reporter, body, data, outputItemsByIndex, outputItemsFallback)
					if !preserveNativeOutput {
						data = patchCodexCompletedOutput(data, outputItemsByIndex, outputItemsFallback)
					}
					if eventType == "response.completed" || eventType == "response.done" {
						cacheCodexReasoningReplayFromCompleted(replayScope, data)
					}
					translatedLine = append([]byte("data: "), data...)
				}
			} else {
				translatedLine = bytes.Clone(line)
			}

			chunks := helps.TranslateStreamWithClaudeInputTokens(ctx, to, responseFormat, req.Model, originalPayload, body, translatedLine, &param, claudeInputTokens)
			for i := range chunks {
				select {
				case out <- cliproxyexecutor.StreamChunk{Payload: chunks[i], Incomplete: isIncompleteEvent}:
					if len(chunks[i]) > 0 {
						emittedCount++
					}
				case <-ctx.Done():
					return
				}
			}
			if terminalSuccess {
				if isIncompleteEvent && len(chunks) == 0 {
					select {
					case out <- cliproxyexecutor.StreamChunk{Incomplete: true}:
					case <-ctx.Done():
					}
				}
				return
			}
		}
		if errScan := scanner.Err(); errScan != nil {
			if ctx.Err() != nil {
				return
			}
			recordError(errScan)
		}
		if pilot && ctx.Err() == nil {
			streamErr := codexPilotTransportFailure(newCodexIncompleteStreamError())
			reporter.PublishFailure(ctx, streamErr)
			select {
			case out <- cliproxyexecutor.StreamChunk{Err: streamErr}:
			case <-ctx.Done():
			}
			return
		}
		if emittedCount == 0 {
			emptyErr := statusErr{code: http.StatusBadGateway, msg: "upstream stream closed before first payload"}
			helps.RecordAPIResponseError(ctx, e.cfg, emptyErr)
			reporter.PublishFailure(ctx, emptyErr)
			return
		}
		streamErr := newCodexIncompleteStreamError()
		helps.RecordAPIResponseError(ctx, e.cfg, streamErr)
		reporter.PublishFailure(ctx, streamErr)
		select {
		case out <- cliproxyexecutor.StreamChunk{Err: streamErr}:
		case <-ctx.Done():
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: httpResp.Header.Clone(), Chunks: out}, nil
}
