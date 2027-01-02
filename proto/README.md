# Table of Contents

- [agent.v1](#agent-v1)
  - Services
    - [agent.v1.Agents](#agent-v1-agents)
      - [Activities](#agent-v1-agents-activities)
        - [agent.v1.CallModel](#agent-v1-callmodel-activity)
        - [agent.v1.ChooseModel](#agent-v1-choosemodel-activity)
  - Messages
    - [agent.v1.CallModelInput](#agent-v1-callmodelinput)
    - [agent.v1.CallModelOutput](#agent-v1-callmodeloutput)
    - [agent.v1.ChooseModelInput](#agent-v1-choosemodelinput)
    - [agent.v1.Context](#agent-v1-context)
    - [agent.v1.Flex](#agent-v1-flex)
    - [agent.v1.Image](#agent-v1-image)
    - [agent.v1.Message](#agent-v1-message)
    - [agent.v1.ModelChoice](#agent-v1-modelchoice)
    - [agent.v1.Move](#agent-v1-move)
    - [agent.v1.MoveCause](#agent-v1-movecause)
    - [agent.v1.Price](#agent-v1-price)
    - [agent.v1.Route](#agent-v1-route)
    - [agent.v1.Served](#agent-v1-served)
    - [agent.v1.State](#agent-v1-state)
    - [agent.v1.State.SessionEntry](#agent-v1-state-sessionentry)
    - [agent.v1.Tool](#agent-v1-tool)
    - [agent.v1.ToolCall](#agent-v1-toolcall)
    - [agent.v1.ToolOutput](#agent-v1-tooloutput)
    - [agent.v1.Tools](#agent-v1-tools)
    - [agent.v1.TranscriptRef](#agent-v1-transcriptref)
    - [agent.v1.Usage](#agent-v1-usage)
    - [agent.v1.Verdict](#agent-v1-verdict)
- [operant.v1](#operant-v1)
  - Services
    - [operant.v1.Archives](#operant-v1-archives)
      - [Activities](#operant-v1-archives-activities)
        - [operant.v1.WriteArchive](#operant-v1-writearchive-activity)
  - Messages
    - [operant.v1.Archive](#operant-v1-archive)
    - [operant.v1.Budget](#operant-v1-budget)
    - [operant.v1.Concluding](#operant-v1-concluding)
    - [operant.v1.Concluding.NextEntry](#operant-v1-concluding-nextentry)
    - [operant.v1.Entry](#operant-v1-entry)
    - [operant.v1.Finding](#operant-v1-finding)
    - [operant.v1.Kind](#operant-v1-kind)
    - [operant.v1.Origin](#operant-v1-origin)
    - [operant.v1.Phase](#operant-v1-phase)
    - [operant.v1.Result](#operant-v1-result)
    - [operant.v1.Resume](#operant-v1-resume)
    - [operant.v1.Spend](#operant-v1-spend)
    - [operant.v1.Spend.SlicesEntry](#operant-v1-spend-slicesentry)
    - [operant.v1.Standing](#operant-v1-standing)
    - [operant.v1.WriteArchiveOutput](#operant-v1-writearchiveoutput)
- [sandbox.v1](#sandbox-v1)
  - Services
    - [sandbox.v1.Commands](#sandbox-v1-commands)
      - [Activities](#sandbox-v1-commands-activities)
        - [sandbox.v1.Output](#sandbox-v1-output-activity)
        - [sandbox.v1.Processes](#sandbox-v1-processes-activity)
        - [sandbox.v1.Run](#sandbox-v1-run-activity)
        - [sandbox.v1.Send](#sandbox-v1-send-activity)
        - [sandbox.v1.Stop](#sandbox-v1-stop-activity)
    - [sandbox.v1.FileTransfers](#sandbox-v1-filetransfers)
      - [Activities](#sandbox-v1-filetransfers-activities)
        - [sandbox.v1.Deposit](#sandbox-v1-deposit-activity)
        - [sandbox.v1.Fetch](#sandbox-v1-fetch-activity)
        - [sandbox.v1.GetFile](#sandbox-v1-getfile-activity)
        - [sandbox.v1.PutFile](#sandbox-v1-putfile-activity)
    - [sandbox.v1.Files](#sandbox-v1-files)
      - [Activities](#sandbox-v1-files-activities)
        - [sandbox.v1.Edit](#sandbox-v1-edit-activity)
        - [sandbox.v1.List](#sandbox-v1-list-activity)
        - [sandbox.v1.Read](#sandbox-v1-read-activity)
        - [sandbox.v1.Search](#sandbox-v1-search-activity)
        - [sandbox.v1.Write](#sandbox-v1-write-activity)
    - [sandbox.v1.Grants](#sandbox-v1-grants)
      - [Activities](#sandbox-v1-grants-activities)
        - [sandbox.v1.Grant](#sandbox-v1-grant-activity)
    - [sandbox.v1.Resolvers](#sandbox-v1-resolvers)
      - [Activities](#sandbox-v1-resolvers-activities)
        - [sandbox.v1.Place](#sandbox-v1-place-activity)
        - [sandbox.v1.Resolve](#sandbox-v1-resolve-activity)
    - [sandbox.v1.Sandboxes](#sandbox-v1-sandboxes)
      - [Workflows](#sandbox-v1-sandboxes-workflows)
        - [sandbox.v1.ReadWriteSandbox](#sandbox-v1-readwritesandbox-workflow)
        - [sandbox.v1.Sandbox](#sandbox-v1-sandbox-workflow)
        - [sandbox.v1.SandboxOrchestrator](#sandbox-v1-sandboxorchestrator-workflow)
      - [Queries](#sandbox-v1-sandboxes-queries)
        - [sandbox.v1.Sandboxes.GetLease](#sandbox-v1-sandboxes-getlease-query)
        - [sandbox.v1.Sandboxes.GetLeases](#sandbox-v1-sandboxes-getleases-query)
      - [Signals](#sandbox-v1-sandboxes-signals)
        - [sandbox.v1.Sandboxes.LeaseRelease](#sandbox-v1-sandboxes-leaserelease-signal)
        - [sandbox.v1.Sandboxes.LeaseRequest](#sandbox-v1-sandboxes-leaserequest-signal)
        - [sandbox.v1.Sandboxes.Request](#sandbox-v1-sandboxes-request-signal)
        - [sandbox.v1.Sandboxes.SandboxAssign](#sandbox-v1-sandboxes-sandboxassign-signal)
        - [sandbox.v1.Sandboxes.SandboxLeaseDeny](#sandbox-v1-sandboxes-sandboxleasedeny-signal)
        - [sandbox.v1.Sandboxes.SandboxLeaseGrant](#sandbox-v1-sandboxes-sandboxleasegrant-signal)
  - Messages
    - [sandbox.v1.DenyCause](#sandbox-v1-denycause)
    - [sandbox.v1.DepositInput](#sandbox-v1-depositinput)
    - [sandbox.v1.DepositResult](#sandbox-v1-depositresult)
    - [sandbox.v1.EditArgs](#sandbox-v1-editargs)
    - [sandbox.v1.EditInput](#sandbox-v1-editinput)
    - [sandbox.v1.EditResult](#sandbox-v1-editresult)
    - [sandbox.v1.FetchInput](#sandbox-v1-fetchinput)
    - [sandbox.v1.FetchResult](#sandbox-v1-fetchresult)
    - [sandbox.v1.GetFileInput](#sandbox-v1-getfileinput)
    - [sandbox.v1.GetFileResult](#sandbox-v1-getfileresult)
    - [sandbox.v1.GetLeaseOutput](#sandbox-v1-getleaseoutput)
    - [sandbox.v1.GetLeasesOutput](#sandbox-v1-getleasesoutput)
    - [sandbox.v1.GrantAccess](#sandbox-v1-grantaccess)
    - [sandbox.v1.GrantInput](#sandbox-v1-grantinput)
    - [sandbox.v1.GrantResult](#sandbox-v1-grantresult)
    - [sandbox.v1.Identity](#sandbox-v1-identity)
    - [sandbox.v1.Image](#sandbox-v1-image)
    - [sandbox.v1.ImageLimits](#sandbox-v1-imagelimits)
    - [sandbox.v1.Kind](#sandbox-v1-kind)
    - [sandbox.v1.Lease](#sandbox-v1-lease)
    - [sandbox.v1.LeaseReleaseInput](#sandbox-v1-leasereleaseinput)
    - [sandbox.v1.LeaseRequestInput](#sandbox-v1-leaserequestinput)
    - [sandbox.v1.Lines](#sandbox-v1-lines)
    - [sandbox.v1.ListArgs](#sandbox-v1-listargs)
    - [sandbox.v1.ListInput](#sandbox-v1-listinput)
    - [sandbox.v1.ListResult](#sandbox-v1-listresult)
    - [sandbox.v1.Mode](#sandbox-v1-mode)
    - [sandbox.v1.OutputArgs](#sandbox-v1-outputargs)
    - [sandbox.v1.OutputInput](#sandbox-v1-outputinput)
    - [sandbox.v1.OutputResult](#sandbox-v1-outputresult)
    - [sandbox.v1.PlaceInput](#sandbox-v1-placeinput)
    - [sandbox.v1.PlaceResult](#sandbox-v1-placeresult)
    - [sandbox.v1.ProcessesResult](#sandbox-v1-processesresult)
    - [sandbox.v1.PutFileInput](#sandbox-v1-putfileinput)
    - [sandbox.v1.PutFileResult](#sandbox-v1-putfileresult)
    - [sandbox.v1.ReadArgs](#sandbox-v1-readargs)
    - [sandbox.v1.ReadInput](#sandbox-v1-readinput)
    - [sandbox.v1.ReadKind](#sandbox-v1-readkind)
    - [sandbox.v1.ReadResult](#sandbox-v1-readresult)
    - [sandbox.v1.RequestInput](#sandbox-v1-requestinput)
    - [sandbox.v1.ResolveInput](#sandbox-v1-resolveinput)
    - [sandbox.v1.ResolveResult](#sandbox-v1-resolveresult)
    - [sandbox.v1.RunArgs](#sandbox-v1-runargs)
    - [sandbox.v1.RunArgs.EnvEntry](#sandbox-v1-runargs-enventry)
    - [sandbox.v1.RunInput](#sandbox-v1-runinput)
    - [sandbox.v1.RunResult](#sandbox-v1-runresult)
    - [sandbox.v1.SandboxAssignInput](#sandbox-v1-sandboxassigninput)
    - [sandbox.v1.SandboxInput](#sandbox-v1-sandboxinput)
    - [sandbox.v1.SandboxLeaseDenyInput](#sandbox-v1-sandboxleasedenyinput)
    - [sandbox.v1.SandboxLeaseGrantInput](#sandbox-v1-sandboxleasegrantinput)
    - [sandbox.v1.SearchArgs](#sandbox-v1-searchargs)
    - [sandbox.v1.SearchInput](#sandbox-v1-searchinput)
    - [sandbox.v1.SearchResult](#sandbox-v1-searchresult)
    - [sandbox.v1.SendArgs](#sandbox-v1-sendargs)
    - [sandbox.v1.SendInput](#sandbox-v1-sendinput)
    - [sandbox.v1.StopArgs](#sandbox-v1-stopargs)
    - [sandbox.v1.StopResult](#sandbox-v1-stopresult)
    - [sandbox.v1.TypeSpec](#sandbox-v1-typespec)
    - [sandbox.v1.WriteArgs](#sandbox-v1-writeargs)
    - [sandbox.v1.WriteInput](#sandbox-v1-writeinput)
    - [sandbox.v1.WriteResult](#sandbox-v1-writeresult)
- [execd.v1](#execd-v1)
  - Messages
    - [execd.v1.Process](#execd-v1-process)
    - [execd.v1.Reason](#execd-v1-reason)
    - [execd.v1.State](#execd-v1-state)
    - [execd.v1.Status](#execd-v1-status)
- [google.protobuf](#google-protobuf)
  - Messages
    - [google.protobuf.Any](#google-protobuf-any)
    - [google.protobuf.Duration](#google-protobuf-duration)
    - [google.protobuf.Timestamp](#google-protobuf-timestamp)

<a name="agent-v1"></a>
# agent.v1

<a name="agent-v1-services"></a>
## Services

<a name="agent-v1-agents"></a>
## agent.v1.Agents

<pre>
Agents serves an Operant's Agent: the model it calls.
</pre>

**Options:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>task_queue</td><td>operant</td></tr>
</table>

<a name="agent-v1-agents-activities"></a>
### Activities

---
<a name="agent-v1-callmodel-activity"></a>
### agent.v1.CallModel



**Input:** [agent.v1.CallModelInput](#agent-v1-callmodelinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>append</td>
<td><a href="#agent-v1-message">agent.v1.Message</a></td>
<td><pre>
append is the messages added since the ref's last message.<br>

json_name: append
go_name: Append</pre></td>
</tr><tr>
<td>context</td>
<td><a href="#agent-v1-context">agent.v1.Context</a></td>
<td><pre>
context is the whole conversation, sent only in a run recorded before
transcript-v1; from it, transcript and append stand in its place.<br>

json_name: context
go_name: Context</pre></td>
</tr><tr>
<td>effort</td>
<td>string</td>
<td><pre>
effort is the route's; empty is the model's default.<br>

json_name: effort
go_name: Effort</pre></td>
</tr><tr>
<td>endpoint</td>
<td>string</td>
<td><pre>
endpoint is the route's; empty is the provider's own choice.<br>

json_name: endpoint
go_name: Endpoint</pre></td>
</tr><tr>
<td>max_output</td>
<td>uint32</td>
<td><pre>
max_output is the route's; zero is the adapter's default.<br>

json_name: maxOutput
go_name: MaxOutput</pre></td>
</tr><tr>
<td>model</td>
<td>string</td>
<td><pre>
model is never empty.<br>

json_name: model
go_name: Model</pre></td>
</tr><tr>
<td>provider</td>
<td>string</td>
<td><pre>
provider names who serves model; empty is anthropic.<br>

json_name: provider
go_name: Provider</pre></td>
</tr><tr>
<td>timeout</td>
<td><a href="#google-protobuf-duration">google.protobuf.Duration</a></td>
<td><pre>
timeout is the route's: what bounds one attempt at this call. Unset is the
adapter's own bound. A timeout past nine minutes is served by a streaming
call, and an adapter cuts an attempt at one hour at the longest.<br>

json_name: timeout
go_name: Timeout</pre></td>
</tr><tr>
<td>tools</td>
<td><a href="#agent-v1-tools">agent.v1.Tools</a></td>
<td><pre>
json_name: tools
go_name: Tools</pre></td>
</tr><tr>
<td>transcript</td>
<td><a href="#agent-v1-transcriptref">agent.v1.TranscriptRef</a></td>
<td><pre>
transcript is the ref the call reads its prefix from; the prompt is that
prefix then append.<br>

json_name: transcript
go_name: Transcript</pre></td>
</tr><tr>
<td>zdr</td>
<td>bool</td>
<td><pre>
zdr is the route's: the provider sends only to endpoints that keep no
data, and the call fails as ModelMismatch if another endpoint served it.<br>

json_name: zdr
go_name: Zdr</pre></td>
</tr>
</table>

**Output:** [agent.v1.CallModelOutput](#agent-v1-callmodeloutput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>reply</td>
<td><a href="#agent-v1-message">agent.v1.Message</a></td>
<td><pre>
json_name: reply
go_name: Reply</pre></td>
</tr><tr>
<td>served</td>
<td><a href="#agent-v1-served">agent.v1.Served</a></td>
<td><pre>
served is what the provider's reply names as having served the call.<br>

json_name: served
go_name: Served</pre></td>
</tr><tr>
<td>transcript</td>
<td><a href="#agent-v1-transcriptref">agent.v1.TranscriptRef</a></td>
<td><pre>
transcript is the ref through reply.<br>

json_name: transcript
go_name: Transcript</pre></td>
</tr><tr>
<td>usage</td>
<td><a href="#agent-v1-usage">agent.v1.Usage</a></td>
<td><pre>
usage is what the call spent.<br>

json_name: usage
go_name: Usage</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>heartbeat_timeout</td><td>30 seconds</td></tr>
<tr><td>schedule_to_close_timeout</td><td>10 minutes</td></tr>
</table>

---
<a name="agent-v1-choosemodel-activity"></a>
### agent.v1.ChooseModel



**Input:** [agent.v1.ChooseModelInput](#agent-v1-choosemodelinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>allow</td>
<td>string</td>
<td><pre>
allow is the providers the run's data may go to; empty allows every
provider the worker serves.<br>

json_name: allow
go_name: Allow</pre></td>
</tr><tr>
<td>data</td>
<td>string</td>
<td><pre>
data is the definition's data class, such as confidential; empty is
none. Only routes cleared for it are kept.<br>

json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>job</td>
<td>string</td>
<td><pre>
json_name: job
go_name: Job</pre></td>
</tr><tr>
<td>model</td>
<td>string</td>
<td><pre>
model pins the job to one model, the maker's id; empty pins none.<br>

json_name: model
go_name: Model</pre></td>
</tr><tr>
<td>operant</td>
<td>string</td>
<td><pre>
operant is the workflow type: an Operant's name, or a reviewer's
<operant>/review/<name>.<br>

json_name: operant
go_name: Operant</pre></td>
</tr>
</table>

**Output:** [agent.v1.ModelChoice](#agent-v1-modelchoice)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>config</td>
<td>string</td>
<td><pre>
config is the Name of the ModelConfig that answered.<br>

json_name: config
go_name: Config</pre></td>
</tr><tr>
<td>current</td>
<td>uint32</td>
<td><pre>
current is the index in order of the route the run calls, and of State.provider
and State.model; unset is the first route. It only grows, so a choice makes at
most len(order)-1 moves.<br>

json_name: current
go_name: Current</pre></td>
</tr><tr>
<td>data</td>
<td>string</td>
<td><pre>
data is the data class every route of order is cleared for; empty is none.<br>

json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>flex</td>
<td><a href="#agent-v1-flex">agent.v1.Flex</a></td>
<td><pre>
json_name: flex
go_name: Flex</pre></td>
</tr><tr>
<td>job</td>
<td>string</td>
<td><pre>
job is the definition's Job.Type.<br>

json_name: job
go_name: Job</pre></td>
</tr><tr>
<td>moves</td>
<td><a href="#agent-v1-move">agent.v1.Move</a></td>
<td><pre>
moves are the moves the run has made within this choice, in order.<br>

json_name: moves
go_name: Moves</pre></td>
</tr><tr>
<td>order</td>
<td><a href="#agent-v1-route">agent.v1.Route</a></td>
<td><pre>
order is the routes the run may use, first the one it starts on, each
inside the definition's Allow and served by the worker.<br>

json_name: order
go_name: Order</pre></td>
</tr><tr>
<td>revision</td>
<td>string</td>
<td><pre>
revision is the config's version as it answered, such as a file's sha256.<br>

json_name: revision
go_name: Revision</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>schedule_to_close_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>20 seconds</td></tr>
</table>

<a name="agent-v1-messages"></a>
## Messages

<a name="agent-v1-callmodelinput"></a>
### agent.v1.CallModelInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>append</td>
<td><a href="#agent-v1-message">agent.v1.Message</a></td>
<td><pre>
append is the messages added since the ref's last message.<br>

json_name: append
go_name: Append</pre></td>
</tr><tr>
<td>context</td>
<td><a href="#agent-v1-context">agent.v1.Context</a></td>
<td><pre>
context is the whole conversation, sent only in a run recorded before
transcript-v1; from it, transcript and append stand in its place.<br>

json_name: context
go_name: Context</pre></td>
</tr><tr>
<td>effort</td>
<td>string</td>
<td><pre>
effort is the route's; empty is the model's default.<br>

json_name: effort
go_name: Effort</pre></td>
</tr><tr>
<td>endpoint</td>
<td>string</td>
<td><pre>
endpoint is the route's; empty is the provider's own choice.<br>

json_name: endpoint
go_name: Endpoint</pre></td>
</tr><tr>
<td>max_output</td>
<td>uint32</td>
<td><pre>
max_output is the route's; zero is the adapter's default.<br>

json_name: maxOutput
go_name: MaxOutput</pre></td>
</tr><tr>
<td>model</td>
<td>string</td>
<td><pre>
model is never empty.<br>

json_name: model
go_name: Model</pre></td>
</tr><tr>
<td>provider</td>
<td>string</td>
<td><pre>
provider names who serves model; empty is anthropic.<br>

json_name: provider
go_name: Provider</pre></td>
</tr><tr>
<td>timeout</td>
<td><a href="#google-protobuf-duration">google.protobuf.Duration</a></td>
<td><pre>
timeout is the route's: what bounds one attempt at this call. Unset is the
adapter's own bound. A timeout past nine minutes is served by a streaming
call, and an adapter cuts an attempt at one hour at the longest.<br>

json_name: timeout
go_name: Timeout</pre></td>
</tr><tr>
<td>tools</td>
<td><a href="#agent-v1-tools">agent.v1.Tools</a></td>
<td><pre>
json_name: tools
go_name: Tools</pre></td>
</tr><tr>
<td>transcript</td>
<td><a href="#agent-v1-transcriptref">agent.v1.TranscriptRef</a></td>
<td><pre>
transcript is the ref the call reads its prefix from; the prompt is that
prefix then append.<br>

json_name: transcript
go_name: Transcript</pre></td>
</tr><tr>
<td>zdr</td>
<td>bool</td>
<td><pre>
zdr is the route's: the provider sends only to endpoints that keep no
data, and the call fails as ModelMismatch if another endpoint served it.<br>

json_name: zdr
go_name: Zdr</pre></td>
</tr>
</table>



<a name="agent-v1-callmodeloutput"></a>
### agent.v1.CallModelOutput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>reply</td>
<td><a href="#agent-v1-message">agent.v1.Message</a></td>
<td><pre>
json_name: reply
go_name: Reply</pre></td>
</tr><tr>
<td>served</td>
<td><a href="#agent-v1-served">agent.v1.Served</a></td>
<td><pre>
served is what the provider's reply names as having served the call.<br>

json_name: served
go_name: Served</pre></td>
</tr><tr>
<td>transcript</td>
<td><a href="#agent-v1-transcriptref">agent.v1.TranscriptRef</a></td>
<td><pre>
transcript is the ref through reply.<br>

json_name: transcript
go_name: Transcript</pre></td>
</tr><tr>
<td>usage</td>
<td><a href="#agent-v1-usage">agent.v1.Usage</a></td>
<td><pre>
usage is what the call spent.<br>

json_name: usage
go_name: Usage</pre></td>
</tr>
</table>



<a name="agent-v1-choosemodelinput"></a>
### agent.v1.ChooseModelInput

<pre>
ChooseModelInput is what the worker's model config is asked.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>allow</td>
<td>string</td>
<td><pre>
allow is the providers the run's data may go to; empty allows every
provider the worker serves.<br>

json_name: allow
go_name: Allow</pre></td>
</tr><tr>
<td>data</td>
<td>string</td>
<td><pre>
data is the definition's data class, such as confidential; empty is
none. Only routes cleared for it are kept.<br>

json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>job</td>
<td>string</td>
<td><pre>
json_name: job
go_name: Job</pre></td>
</tr><tr>
<td>model</td>
<td>string</td>
<td><pre>
model pins the job to one model, the maker's id; empty pins none.<br>

json_name: model
go_name: Model</pre></td>
</tr><tr>
<td>operant</td>
<td>string</td>
<td><pre>
operant is the workflow type: an Operant's name, or a reviewer's
<operant>/review/<name>.<br>

json_name: operant
go_name: Operant</pre></td>
</tr>
</table>



<a name="agent-v1-context"></a>
### agent.v1.Context

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>messages</td>
<td><a href="#agent-v1-message">agent.v1.Message</a></td>
<td><pre>
json_name: messages
go_name: Messages</pre></td>
</tr>
</table>



<a name="agent-v1-flex"></a>
### agent.v1.Flex

<pre>
Flex is how far a job's run may move from the first route of its order.
</pre>

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>FLEX_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>FLEX_PINNED</td>
<td><pre>
FLEX_PINNED keeps the first route.
</pre></td>
</tr><tr>
<td>FLEX_SAME_TIER</td>
<td><pre>
FLEX_SAME_TIER moves only to a route of the first one's tier.
</pre></td>
</tr><tr>
<td>FLEX_ANY_CAPABLE</td>
<td><pre>
FLEX_ANY_CAPABLE moves to any route of the order.
</pre></td>
</tr><tr>
<td>FLEX_SAME_MODEL</td>
<td><pre>
FLEX_SAME_MODEL moves only to a route of the first one's model.
</pre></td>
</tr>
</table>

<a name="agent-v1-image"></a>
### agent.v1.Image

<pre>
Image is a picture as the model takes it in.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>data</td>
<td>bytes</td>
<td><pre>
json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>height</td>
<td>uint32</td>
<td><pre>
json_name: height
go_name: Height</pre></td>
</tr><tr>
<td>media_type</td>
<td>string</td>
<td><pre>
media_type is image/png, image/jpeg, image/gif or image/webp.<br>

json_name: mediaType
go_name: MediaType</pre></td>
</tr><tr>
<td>width</td>
<td>uint32</td>
<td><pre>
width and height are in pixels, as of data.<br>

json_name: width
go_name: Width</pre></td>
</tr>
</table>



<a name="agent-v1-message"></a>
### agent.v1.Message

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>content</td>
<td>string</td>
<td><pre>
json_name: content
go_name: Content</pre></td>
</tr><tr>
<td>role</td>
<td>string</td>
<td><pre>
role is "system", "user", "assistant", or "tool".<br>

json_name: role
go_name: Role</pre></td>
</tr><tr>
<td>tool_calls</td>
<td><a href="#agent-v1-toolcall">agent.v1.ToolCall</a></td>
<td><pre>
json_name: toolCalls
go_name: ToolCalls</pre></td>
</tr><tr>
<td>tool_outputs</td>
<td><a href="#agent-v1-tooloutput">agent.v1.ToolOutput</a></td>
<td><pre>
json_name: toolOutputs
go_name: ToolOutputs</pre></td>
</tr>
</table>



<a name="agent-v1-modelchoice"></a>
### agent.v1.ModelChoice

<pre>
ModelChoice is a model config's answer for a run's job, recorded at the
run's start and at each continue-as-new, so replay reads it and never the
config.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>config</td>
<td>string</td>
<td><pre>
config is the Name of the ModelConfig that answered.<br>

json_name: config
go_name: Config</pre></td>
</tr><tr>
<td>current</td>
<td>uint32</td>
<td><pre>
current is the index in order of the route the run calls, and of State.provider
and State.model; unset is the first route. It only grows, so a choice makes at
most len(order)-1 moves.<br>

json_name: current
go_name: Current</pre></td>
</tr><tr>
<td>data</td>
<td>string</td>
<td><pre>
data is the data class every route of order is cleared for; empty is none.<br>

json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>flex</td>
<td><a href="#agent-v1-flex">agent.v1.Flex</a></td>
<td><pre>
json_name: flex
go_name: Flex</pre></td>
</tr><tr>
<td>job</td>
<td>string</td>
<td><pre>
job is the definition's Job.Type.<br>

json_name: job
go_name: Job</pre></td>
</tr><tr>
<td>moves</td>
<td><a href="#agent-v1-move">agent.v1.Move</a></td>
<td><pre>
moves are the moves the run has made within this choice, in order.<br>

json_name: moves
go_name: Moves</pre></td>
</tr><tr>
<td>order</td>
<td><a href="#agent-v1-route">agent.v1.Route</a></td>
<td><pre>
order is the routes the run may use, first the one it starts on, each
inside the definition's Allow and served by the worker.<br>

json_name: order
go_name: Order</pre></td>
</tr><tr>
<td>revision</td>
<td>string</td>
<td><pre>
revision is the config's version as it answered, such as a file's sha256.<br>

json_name: revision
go_name: Revision</pre></td>
</tr>
</table>



<a name="agent-v1-move"></a>
### agent.v1.Move

<pre>
Move is one step of a run from a route of its order to another.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cause</td>
<td><a href="#agent-v1-movecause">agent.v1.MoveCause</a></td>
<td><pre>
json_name: cause
go_name: Cause</pre></td>
</tr><tr>
<td>from</td>
<td>uint32</td>
<td><pre>
from and to index ModelChoice.order.<br>

json_name: from
go_name: From</pre></td>
</tr><tr>
<td>to</td>
<td>uint32</td>
<td><pre>
json_name: to
go_name: To</pre></td>
</tr>
</table>



<a name="agent-v1-movecause"></a>
### agent.v1.MoveCause

<pre>
MoveCause is why a run left one route for another.
</pre>

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>MOVE_CAUSE_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>MOVE_CAUSE_UNAVAILABLE</td>
<td><pre>
MOVE_CAUSE_UNAVAILABLE is a call that failed as Unavailable, a timeout of the
call's window included.
</pre></td>
</tr><tr>
<td>MOVE_CAUSE_SPEND_LIMIT</td>
<td><pre>
MOVE_CAUSE_SPEND_LIMIT is a call the provider refused at its spend limit.
</pre></td>
</tr><tr>
<td>MOVE_CAUSE_COST</td>
<td><pre>
MOVE_CAUSE_COST is the re-choice at continue-as-new taking a new first route.
The re-choice is recorded as the new ModelChoice, so no Move carries this cause.
</pre></td>
</tr>
</table>

<a name="agent-v1-price"></a>
### agent.v1.Price

<pre>
Price is USD per million tokens.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cache_read</td>
<td>double</td>
<td><pre>
json_name: cacheRead
go_name: CacheRead</pre></td>
</tr><tr>
<td>cache_write</td>
<td>double</td>
<td><pre>
json_name: cacheWrite
go_name: CacheWrite</pre></td>
</tr><tr>
<td>input</td>
<td>double</td>
<td><pre>
json_name: input
go_name: Input</pre></td>
</tr><tr>
<td>output</td>
<td>double</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr>
</table>



<a name="agent-v1-route"></a>
### agent.v1.Route

<pre>
Route is one model a provider serves.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>effort</td>
<td>string</td>
<td><pre>
effort is low, medium, high, xhigh or max.<br>

json_name: effort
go_name: Effort</pre></td>
</tr><tr>
<td>endpoint</td>
<td>string</td>
<td><pre>
json_name: endpoint
go_name: Endpoint</pre></td>
</tr><tr>
<td>max_output</td>
<td>uint32</td>
<td><pre>
max_output is the most tokens a reply may hold; zero is the adapter's default.<br>

json_name: maxOutput
go_name: MaxOutput</pre></td>
</tr><tr>
<td>model</td>
<td>string</td>
<td><pre>
model is the maker's id; the adapter sends its provider's spelling.<br>

json_name: model
go_name: Model</pre></td>
</tr><tr>
<td>price</td>
<td><a href="#agent-v1-price">agent.v1.Price</a></td>
<td><pre>
json_name: price
go_name: Price</pre></td>
</tr><tr>
<td>provider</td>
<td>string</td>
<td><pre>
json_name: provider
go_name: Provider</pre></td>
</tr><tr>
<td>tier</td>
<td>string</td>
<td><pre>
tier is what FLEX_SAME_TIER compares for equality; empty matches none.<br>

json_name: tier
go_name: Tier</pre></td>
</tr><tr>
<td>timeout</td>
<td><a href="#google-protobuf-duration">google.protobuf.Duration</a></td>
<td><pre>
timeout bounds one attempt and sets the window of a call, so a stalled call
moves sooner and a long read fits; unset is the adapter's, nine minutes; an adapter cuts an attempt at one hour
at the longest.<br>

json_name: timeout
go_name: Timeout</pre></td>
</tr><tr>
<td>zdr</td>
<td>bool</td>
<td><pre>
json_name: zdr
go_name: Zdr</pre></td>
</tr>
</table>



<a name="agent-v1-served"></a>
### agent.v1.Served

<pre>
Served is the model and endpoint a provider says answered a call.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>endpoint</td>
<td>string</td>
<td><pre>
endpoint is the endpoint the reply names; empty where the provider names none.<br>

json_name: endpoint
go_name: Endpoint</pre></td>
</tr><tr>
<td>model</td>
<td>string</td>
<td><pre>
model is the model the reply names, in the provider's spelling.<br>

json_name: model
go_name: Model</pre></td>
</tr>
</table>



<a name="agent-v1-state"></a>
### agent.v1.State

<pre>
State is an Operant's Agent: what it is offered, what it has said, and
its toolsets' state.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>context</td>
<td><a href="#agent-v1-context">agent.v1.Context</a></td>
<td><pre>
context is the messages transcript does not hold yet. Its meaning depends
on transcript-v1: in a run recorded before it, the whole conversation.<br>

json_name: context
go_name: Context</pre></td>
</tr><tr>
<td>model</td>
<td>string</td>
<td><pre>
json_name: model
go_name: Model</pre></td>
</tr><tr>
<td>model_choice</td>
<td><a href="#agent-v1-modelchoice">agent.v1.ModelChoice</a></td>
<td><pre>
model_choice is unset in a pinned run, and in a run recorded before it.<br>

json_name: modelChoice
go_name: ModelChoice</pre></td>
</tr><tr>
<td>provider</td>
<td>string</td>
<td><pre>
provider is empty in a run recorded before it, which is anthropic.<br>

json_name: provider
go_name: Provider</pre></td>
</tr><tr>
<td>reply</td>
<td><a href="#agent-v1-message">agent.v1.Message</a></td>
<td><pre>
reply is the latest reply, held in transcript so the workflow reads its
open calls without touching the store. Unset before the first call of a
run resumed from a whole context.<br>

json_name: reply
go_name: Reply</pre></td>
</tr><tr>
<td>session</td>
<td><a href="#agent-v1-state-sessionentry">agent.v1.State.SessionEntry</a></td>
<td><pre>
session is keyed by toolset, and cleared on a new sandbox; see agent.Session.<br>

json_name: session
go_name: Session</pre></td>
</tr><tr>
<td>tools</td>
<td><a href="#agent-v1-tools">agent.v1.Tools</a></td>
<td><pre>
json_name: tools
go_name: Tools</pre></td>
</tr><tr>
<td>transcript</td>
<td><a href="#agent-v1-transcriptref">agent.v1.TranscriptRef</a></td>
<td><pre>
transcript is unset in a run recorded before transcript-v1.<br>

json_name: transcript
go_name: Transcript</pre></td>
</tr><tr>
<td>verdicts</td>
<td><a href="#agent-v1-verdict">agent.v1.Verdict</a></td>
<td><pre>
verdicts are in call order, kept through continue-as-new.<br>

json_name: verdicts
go_name: Verdicts</pre></td>
</tr>
</table>



<a name="agent-v1-state-sessionentry"></a>
### agent.v1.State.SessionEntry

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>value</td>
<td><a href="#google-protobuf-any">google.protobuf.Any</a></td>
<td><pre>
json_name: value
go_name: Value</pre></td>
</tr>
</table>



<a name="agent-v1-tool"></a>
### agent.v1.Tool

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>description</td>
<td>string</td>
<td><pre>
json_name: description
go_name: Description</pre></td>
</tr><tr>
<td>guarded</td>
<td>bool</td>
<td><pre>
guarded is recorded at run start when a rule of the definition names the
tool: each of its calls then records a Verdict.<br>

json_name: guarded
go_name: Guarded</pre></td>
</tr><tr>
<td>input_schema</td>
<td>string</td>
<td><pre>
input_schema is JSON Schema for the tool's arguments.<br>

json_name: inputSchema
go_name: InputSchema</pre></td>
</tr><tr>
<td>name</td>
<td>string</td>
<td><pre>
json_name: name
go_name: Name</pre></td>
</tr>
</table>



<a name="agent-v1-toolcall"></a>
### agent.v1.ToolCall

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>id</td>
<td>string</td>
<td><pre>
json_name: id
go_name: Id</pre></td>
</tr><tr>
<td>input</td>
<td>string</td>
<td><pre>
input is the call's JSON arguments.<br>

json_name: input
go_name: Input</pre></td>
</tr><tr>
<td>name</td>
<td>string</td>
<td><pre>
json_name: name
go_name: Name</pre></td>
</tr>
</table>



<a name="agent-v1-tooloutput"></a>
### agent.v1.ToolOutput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>error</td>
<td>bool</td>
<td><pre>
error marks output that is the call's refusal, not its result.<br>

json_name: error
go_name: Error</pre></td>
</tr><tr>
<td>image</td>
<td><a href="#agent-v1-image">agent.v1.Image</a></td>
<td><pre>
image is a picture the call returned, kept in the context beside output.<br>

json_name: image
go_name: Image</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>tool_call_id</td>
<td>string</td>
<td><pre>
json_name: toolCallId
go_name: ToolCallId</pre></td>
</tr>
</table>



<a name="agent-v1-tools"></a>
### agent.v1.Tools

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>tools</td>
<td><a href="#agent-v1-tool">agent.v1.Tool</a></td>
<td><pre>
json_name: tools
go_name: Tools</pre></td>
</tr>
</table>



<a name="agent-v1-transcriptref"></a>
### agent.v1.TranscriptRef

<pre>
TranscriptRef names the first length messages of one Agent's conversation,
kept in the transcript store.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>head</td>
<td>string</td>
<td><pre>
head is the sha256 of the last Page; empty at length 0.<br>

json_name: head
go_name: Head</pre></td>
</tr><tr>
<td>id</td>
<td>string</td>
<td><pre>
id names one Agent's transcript.<br>

json_name: id
go_name: Id</pre></td>
</tr><tr>
<td>length</td>
<td>uint32</td>
<td><pre>
length is the count of messages in the prefix.<br>

json_name: length
go_name: Length</pre></td>
</tr>
</table>



<a name="agent-v1-usage"></a>
### agent.v1.Usage

<pre>
Usage is the tokens one model call spent, as its provider reports them.
The workflow sums them; the Agent never sees them.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cache_creation_input_tokens</td>
<td>uint64</td>
<td><pre>
cache_creation_input_tokens are the input tokens written to the cache.<br>

json_name: cacheCreationInputTokens
go_name: CacheCreationInputTokens</pre></td>
</tr><tr>
<td>cache_read_input_tokens</td>
<td>uint64</td>
<td><pre>
cache_read_input_tokens are the input tokens read from the cache.<br>

json_name: cacheReadInputTokens
go_name: CacheReadInputTokens</pre></td>
</tr><tr>
<td>input_tokens</td>
<td>uint64</td>
<td><pre>
input_tokens are the input tokens not read from or written to the cache.<br>

json_name: inputTokens
go_name: InputTokens</pre></td>
</tr><tr>
<td>output_tokens</td>
<td>uint64</td>
<td><pre>
output_tokens are the tokens the model generated.<br>

json_name: outputTokens
go_name: OutputTokens</pre></td>
</tr>
</table>



<a name="agent-v1-verdict"></a>
### agent.v1.Verdict

<pre>
Verdict is the policy's answer to one call of a guarded tool.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>allowed</td>
<td>bool</td>
<td><pre>
json_name: allowed
go_name: Allowed</pre></td>
</tr><tr>
<td>call_id</td>
<td>string</td>
<td><pre>
call_id is the ToolCall's id.<br>

json_name: callId
go_name: CallId</pre></td>
</tr><tr>
<td>reason</td>
<td>string</td>
<td><pre>
reason is every refusing rule's, joined by "; ". Empty when allowed.<br>

json_name: reason
go_name: Reason</pre></td>
</tr><tr>
<td>tool</td>
<td>string</td>
<td><pre>
json_name: tool
go_name: Tool</pre></td>
</tr>
</table>



<a name="operant-v1"></a>
# operant.v1

<a name="operant-v1-services"></a>
## Services

<a name="operant-v1-archives"></a>
## operant.v1.Archives

<pre>
Archives serves the archive records of the Operants that close.
</pre>

**Options:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>task_queue</td><td>operant</td></tr>
</table>

<a name="operant-v1-archives-activities"></a>
### Activities

---
<a name="operant-v1-writearchive-activity"></a>
### operant.v1.WriteArchive

<pre>
WriteArchive writes an Operant's archive record beside its transcript, in
the transcript store the operant worker alone writes.
</pre>

**Input:** [operant.v1.Archive](#operant-v1-archive)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>archived_at</td>
<td><a href="#google-protobuf-timestamp">google.protobuf.Timestamp</a></td>
<td><pre>
json_name: archivedAt
go_name: ArchivedAt</pre></td>
</tr><tr>
<td>charter</td>
<td><a href="#google-protobuf-any">google.protobuf.Any</a></td>
<td><pre>
charter is the Charter the run received, as the Temporal payload that
carried it, packed in an Any.<br>

json_name: charter
go_name: Charter</pre></td>
</tr><tr>
<td>name</td>
<td>string</td>
<td><pre>
name is the definition's registered name.<br>

json_name: name
go_name: Name</pre></td>
</tr><tr>
<td>origin</td>
<td><a href="#operant-v1-origin">operant.v1.Origin</a></td>
<td><pre>
json_name: origin
go_name: Origin</pre></td>
</tr><tr>
<td>result</td>
<td><a href="#operant-v1-result">operant.v1.Result</a></td>
<td><pre>
result is the last Result, if any.<br>

json_name: result
go_name: Result</pre></td>
</tr><tr>
<td>resume</td>
<td><a href="#operant-v1-resume">operant.v1.Resume</a></td>
<td><pre>
resume is the run's Resume, normalized: asleep, not waiting, no lease,
every sub closed, and each slice still reserved for a sub charged whole
to spent, so none is reserved.<br>

json_name: resume
go_name: Resume</pre></td>
</tr><tr>
<td>task_queue</td>
<td>string</td>
<td><pre>
json_name: taskQueue
go_name: TaskQueue</pre></td>
</tr>
</table>

**Output:** [operant.v1.WriteArchiveOutput](#operant-v1-writearchiveoutput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>schedule_to_close_timeout</td><td>1 hour</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

<a name="operant-v1-messages"></a>
## Messages

<a name="operant-v1-archive"></a>
### operant.v1.Archive

<pre>
Archive is what a closed Operant keeps beside its transcript.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>archived_at</td>
<td><a href="#google-protobuf-timestamp">google.protobuf.Timestamp</a></td>
<td><pre>
json_name: archivedAt
go_name: ArchivedAt</pre></td>
</tr><tr>
<td>charter</td>
<td><a href="#google-protobuf-any">google.protobuf.Any</a></td>
<td><pre>
charter is the Charter the run received, as the Temporal payload that
carried it, packed in an Any.<br>

json_name: charter
go_name: Charter</pre></td>
</tr><tr>
<td>name</td>
<td>string</td>
<td><pre>
name is the definition's registered name.<br>

json_name: name
go_name: Name</pre></td>
</tr><tr>
<td>origin</td>
<td><a href="#operant-v1-origin">operant.v1.Origin</a></td>
<td><pre>
json_name: origin
go_name: Origin</pre></td>
</tr><tr>
<td>result</td>
<td><a href="#operant-v1-result">operant.v1.Result</a></td>
<td><pre>
result is the last Result, if any.<br>

json_name: result
go_name: Result</pre></td>
</tr><tr>
<td>resume</td>
<td><a href="#operant-v1-resume">operant.v1.Resume</a></td>
<td><pre>
resume is the run's Resume, normalized: asleep, not waiting, no lease,
every sub closed, and each slice still reserved for a sub charged whole
to spent, so none is reserved.<br>

json_name: resume
go_name: Resume</pre></td>
</tr><tr>
<td>task_queue</td>
<td>string</td>
<td><pre>
json_name: taskQueue
go_name: TaskQueue</pre></td>
</tr>
</table>



<a name="operant-v1-budget"></a>
### operant.v1.Budget

<pre>
Budget is tokens: the four counts of agent.v1.Usage summed, unweighted.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>tokens</td>
<td>uint64</td>
<td><pre>
json_name: tokens
go_name: Tokens</pre></td>
</tr>
</table>



<a name="operant-v1-concluding"></a>
### operant.v1.Concluding

<pre>
Concluding is what a conclusion keeps between attempts.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>attempt</td>
<td>uint32</td>
<td><pre>
attempt counts the attempts since the Result was last set.<br>

json_name: attempt
go_name: Attempt</pre></td>
</tr><tr>
<td>conclusions</td>
<td>uint32</td>
<td><pre>
conclusions counts the Operant's conclusions over its life.<br>

json_name: conclusions
go_name: Conclusions</pre></td>
</tr><tr>
<td>left_out</td>
<td>string</td>
<td><pre>
left_out is the next Result's LeftOut, as it arises.<br>

json_name: leftOut
go_name: LeftOut</pre></td>
</tr><tr>
<td>next</td>
<td><a href="#operant-v1-concluding-nextentry">operant.v1.Concluding.NextEntry</a></td>
<td><pre>
next is each reviewer's next finding number.<br>

json_name: next
go_name: Next</pre></td>
</tr><tr>
<td>settled</td>
<td><a href="#operant-v1-standing">operant.v1.Standing</a></td>
<td><pre>
json_name: settled
go_name: Settled</pre></td>
</tr><tr>
<td>standing</td>
<td><a href="#operant-v1-standing">operant.v1.Standing</a></td>
<td><pre>
json_name: standing
go_name: Standing</pre></td>
</tr>
</table>



<a name="operant-v1-concluding-nextentry"></a>
### operant.v1.Concluding.NextEntry

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>value</td>
<td>uint32</td>
<td><pre>
json_name: value
go_name: Value</pre></td>
</tr>
</table>



<a name="operant-v1-entry"></a>
### operant.v1.Entry

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>from</td>
<td>string</td>
<td><pre>
json_name: from
go_name: From</pre></td>
</tr><tr>
<td>kind</td>
<td><a href="#operant-v1-kind">operant.v1.Kind</a></td>
<td><pre>
json_name: kind
go_name: Kind</pre></td>
</tr><tr>
<td>payload</td>
<td><a href="#google-protobuf-any">google.protobuf.Any</a></td>
<td><pre>
json_name: payload
go_name: Payload</pre></td>
</tr><tr>
<td>text</td>
<td>string</td>
<td><pre>
json_name: text
go_name: Text</pre></td>
</tr>
</table>



<a name="operant-v1-finding"></a>
### operant.v1.Finding

<pre>
Finding is one thing a reviewer raises. It is raised or it is not.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>id</td>
<td>string</td>
<td><pre>
id is the workflow's, "<reviewer>-<n>", fixed while the finding stands.<br>

json_name: id
go_name: Id</pre></td>
</tr><tr>
<td>text</td>
<td>string</td>
<td><pre>
json_name: text
go_name: Text</pre></td>
</tr><tr>
<td>where</td>
<td>string</td>
<td><pre>
where is a path, a path and line, or empty for the work as a whole.<br>

json_name: where
go_name: Where</pre></td>
</tr>
</table>



<a name="operant-v1-kind"></a>
### operant.v1.Kind

<pre>
Kind is what an inbox entry is, and so how it reads (spec/operant/v1/operant.md).
</pre>

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>KIND_UNSPECIFIED</td>
<td><pre>
The entry was a string of Resume.inbox.
</pre></td>
</tr><tr>
<td>KIND_BRIEF</td>
<td></td>
</tr><tr>
<td>KIND_MESSAGE</td>
<td></td>
</tr><tr>
<td>KIND_FEEDBACK</td>
<td></td>
</tr><tr>
<td>KIND_SUB_RESULT</td>
<td></td>
</tr><tr>
<td>KIND_ESCALATION</td>
<td></td>
</tr><tr>
<td>KIND_ANSWER</td>
<td></td>
</tr><tr>
<td>KIND_INFLUENCE</td>
<td></td>
</tr><tr>
<td>KIND_CLOSING</td>
<td><pre>
The Operant's Close notice, which opens its wrap-up turn.
</pre></td>
</tr><tr>
<td>KIND_REVIVED</td>
<td><pre>
How long the Operant was archived, which opens a revived run's first
turn after its new sandbox's notice.
</pre></td>
</tr>
</table>

<a name="operant-v1-origin"></a>
### operant.v1.Origin

<pre>
Origin is the third workflow argument: unset at a root, or holding only
budget there.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>budget</td>
<td><a href="#operant-v1-budget">operant.v1.Budget</a></td>
<td><pre>
budget is what the run starts with: a sub-Operant's its slice of its
delegator's remainder, or under a plain workflow what that workflow
gives it.<br>

json_name: budget
go_name: Budget</pre></td>
</tr><tr>
<td>delegator</td>
<td>string</td>
<td><pre>
json_name: delegator
go_name: Delegator</pre></td>
</tr><tr>
<td>depth</td>
<td>int32</td>
<td><pre>
depth is the delegator's plus one.<br>

json_name: depth
go_name: Depth</pre></td>
</tr><tr>
<td>start</td>
<td>int32</td>
<td><pre>
start is the count of the delegator's starts under this sub's ID, this one
included, which the sub echoes in each OperantResult. It is unset from a
delegator that predates it.<br>

json_name: start
go_name: Start</pre></td>
</tr>
</table>



<a name="operant-v1-phase"></a>
### operant.v1.Phase

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>PHASE_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>PHASE_WORKING</td>
<td></td>
</tr><tr>
<td>PHASE_CONCLUDING</td>
<td></td>
</tr><tr>
<td>PHASE_ASLEEP</td>
<td></td>
</tr>
</table>

<a name="operant-v1-result"></a>
### operant.v1.Result

<pre>
Result is what the GetResult query answers. Quit set, output and artifacts
are unset.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>artifacts</td>
<td>string</td>
<td><pre>
artifacts are absolute sandbox paths, readable in After.<br>

json_name: artifacts
go_name: Artifacts</pre></td>
</tr><tr>
<td>left_out</td>
<td>string</td>
<td><pre>
json_name: leftOut
go_name: LeftOut</pre></td>
</tr><tr>
<td>output</td>
<td><a href="#google-protobuf-any">google.protobuf.Any</a></td>
<td><pre>
output is the Operant's own output message.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>quit</td>
<td>string</td>
<td><pre>
json_name: quit
go_name: Quit</pre></td>
</tr>
</table>



<a name="operant-v1-resume"></a>
### operant.v1.Resume

<pre>
Resume is set only by continue_as_new.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>agent</td>
<td><a href="#agent-v1-state">agent.v1.State</a></td>
<td><pre>
json_name: agent
go_name: Agent</pre></td>
</tr><tr>
<td>asleep_since</td>
<td><a href="#google-protobuf-timestamp">google.protobuf.Timestamp</a></td>
<td><pre>
asleep_since is when the run began to idle, unset while it does not: Idle
counts from it, through continue-as-new.<br>

json_name: asleepSince
go_name: AsleepSince</pre></td>
</tr><tr>
<td>close</td>
<td>string</td>
<td><pre>
close is the definition's Close, recorded at the first run's start.<br>

json_name: close
go_name: Close</pre></td>
</tr><tr>
<td>concluding</td>
<td><a href="#operant-v1-concluding">operant.v1.Concluding</a></td>
<td><pre>
json_name: concluding
go_name: Concluding</pre></td>
</tr><tr>
<td>entries</td>
<td><a href="#operant-v1-entry">operant.v1.Entry</a></td>
<td><pre>
entries is the inbox.<br>

json_name: entries
go_name: Entries</pre></td>
</tr><tr>
<td>escalation</td>
<td><a href="#operant-v1-entry">operant.v1.Entry</a></td>
<td><pre>
As `Status.escalation`.<br>

json_name: escalation
go_name: Escalation</pre></td>
</tr><tr>
<td>held</td>
<td>bool</td>
<td><pre>
held is set while a failed relet's entries wait for the next Message.<br>

json_name: held
go_name: Held</pre></td>
</tr><tr>
<td>idle</td>
<td><a href="#google-protobuf-duration">google.protobuf.Duration</a></td>
<td><pre>
idle is the definition's Idle, recorded at the first run's start; unset
for never.<br>

json_name: idle
go_name: Idle</pre></td>
</tr><tr>
<td>inbox</td>
<td>string</td>
<td><pre>
inbox is read as entries with no kind, and never written: recorded
histories start from it.<br>

json_name: inbox
go_name: Inbox</pre></td>
</tr><tr>
<td>lease</td>
<td><a href="#sandbox-v1-lease">sandbox.v1.Lease</a></td>
<td><pre>
lease is unset while asleep after a release.<br>

json_name: lease
go_name: Lease</pre></td>
</tr><tr>
<td>one_shot</td>
<td>bool</td>
<td><pre>
one_shot is the definition's OneShot, recorded at the first run's start.<br>

json_name: oneShot
go_name: OneShot</pre></td>
</tr><tr>
<td>phase</td>
<td><a href="#operant-v1-phase">operant.v1.Phase</a></td>
<td><pre>
phase is Working or Asleep: no run continues as new while Concluding.
Unset, as in recorded histories, it is Asleep; any other fails the run
as BadResume.<br>

json_name: phase
go_name: Phase</pre></td>
</tr><tr>
<td>read_write</td>
<td>bool</td>
<td><pre>
read_write records the kind of sandbox this run holds.<br>

json_name: readWrite
go_name: ReadWrite</pre></td>
</tr><tr>
<td>result</td>
<td><a href="#operant-v1-result">operant.v1.Result</a></td>
<td><pre>
result is null until the Agent first stops.<br>

json_name: result
go_name: Result</pre></td>
</tr><tr>
<td>revived_from</td>
<td><a href="#google-protobuf-timestamp">google.protobuf.Timestamp</a></td>
<td><pre>
revived_from is the archived_at of the record operant.Revive started this
run from, and is unset in every other. The run reads how long it was away
from it, and records the running definition again.<br>

json_name: revivedFrom
go_name: RevivedFrom</pre></td>
</tr><tr>
<td>spend</td>
<td><a href="#operant-v1-spend">operant.v1.Spend</a></td>
<td><pre>
json_name: spend
go_name: Spend</pre></td>
</tr><tr>
<td>waiting</td>
<td>bool</td>
<td><pre>
waiting is Working without model calls, until an entry arrives.<br>

json_name: waiting
go_name: Waiting</pre></td>
</tr>
</table>



<a name="operant-v1-spend"></a>
### operant.v1.Spend

<pre>
Spend is what an Operant's workflow holds of its budget. The Agent never
reads any of it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>budget</td>
<td><a href="#operant-v1-budget">operant.v1.Budget</a></td>
<td><pre>
budget is the Origin's plus every grant; unset, spend is unlimited.<br>

json_name: budget
go_name: Budget</pre></td>
</tr><tr>
<td>requested</td>
<td>bool</td>
<td><pre>
requested is set while the run waits on a grant: its own, no model
call made, or one a sub-Operant asked for that its remainder cannot fund.<br>

json_name: requested
go_name: Requested</pre></td>
</tr><tr>
<td>reserved</td>
<td>uint64</td>
<td><pre>
reserved is the slices held by live sub-Operants.<br>

json_name: reserved
go_name: Reserved</pre></td>
</tr><tr>
<td>slices</td>
<td><a href="#operant-v1-spend-slicesentry">operant.v1.Spend.SlicesEntry</a></td>
<td><pre>
slices is each live sub-Operant's slice, by its workflow ID.<br>

json_name: slices
go_name: Slices</pre></td>
</tr><tr>
<td>spent</td>
<td>uint64</td>
<td><pre>
spent is the tokens the run's own model calls spent, plus what each
closed sub-Operant reported spent.<br>

json_name: spent
go_name: Spent</pre></td>
</tr>
</table>



<a name="operant-v1-spend-slicesentry"></a>
### operant.v1.Spend.SlicesEntry

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>value</td>
<td>uint64</td>
<td><pre>
json_name: value
go_name: Value</pre></td>
</tr>
</table>



<a name="operant-v1-standing"></a>
### operant.v1.Standing

<pre>
Standing is a finding and what has become of it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>declined</td>
<td>bool</td>
<td><pre>
declined is set when the latest finish declined it.<br>

json_name: declined
go_name: Declined</pre></td>
</tr><tr>
<td>finding</td>
<td><a href="#operant-v1-finding">operant.v1.Finding</a></td>
<td><pre>
json_name: finding
go_name: Finding</pre></td>
</tr><tr>
<td>held</td>
<td>uint32</td>
<td><pre>
held counts the attempts its reviewer held it against a decline.<br>

json_name: held
go_name: Held</pre></td>
</tr><tr>
<td>reasons</td>
<td>string</td>
<td><pre>
reasons are the Agent's, one per decline, oldest first.<br>

json_name: reasons
go_name: Reasons</pre></td>
</tr><tr>
<td>reviewer</td>
<td>string</td>
<td><pre>
json_name: reviewer
go_name: Reviewer</pre></td>
</tr>
</table>



<a name="operant-v1-writearchiveoutput"></a>
### operant.v1.WriteArchiveOutput

<pre>
WriteArchiveOutput names the key the record was written under.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr>
</table>



<a name="sandbox-v1"></a>
# sandbox.v1

<a name="sandbox-v1-services"></a>
## Services

<a name="sandbox-v1-commands"></a>
## sandbox.v1.Commands

<pre>
Commands is the Command toolset, run by the sandbox's sidecar worker.
Callers route each call to the sandbox's own queue, "sandbox-{sandboxId}".
</pre>

<a name="sandbox-v1-commands-activities"></a>
### Activities

---
<a name="sandbox-v1-output-activity"></a>
### sandbox.v1.Output



**Input:** [sandbox.v1.OutputInput](#sandbox-v1-outputinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-outputargs">sandbox.v1.OutputArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>since</td>
<td>int64</td>
<td><pre>
since is the agent's cursor.<br>

json_name: since
go_name: Since</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.OutputResult](#sandbox-v1-outputresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cursor</td>
<td>int64</td>
<td><pre>
cursor follows the last byte read.<br>

json_name: cursor
go_name: Cursor</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
output ends in a status line.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>state</td>
<td><a href="#execd-v1-state">execd.v1.State</a></td>
<td><pre>
json_name: state
go_name: State</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>heartbeat_timeout</td><td>30 seconds</td></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>10 minutes</td></tr>
</table>

---
<a name="sandbox-v1-processes-activity"></a>
### sandbox.v1.Processes



**Output:** [sandbox.v1.ProcessesResult](#sandbox-v1-processesresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>output</td>
<td>string</td>
<td><pre>
output is a line per process.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>processes</td>
<td><a href="#execd-v1-process">execd.v1.Process</a></td>
<td><pre>
processes are the calling agent's, sorted by start time.<br>

json_name: processes
go_name: Processes</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>30 seconds</td></tr>
</table>

---
<a name="sandbox-v1-run-activity"></a>
### sandbox.v1.Run



**Input:** [sandbox.v1.RunInput](#sandbox-v1-runinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-runargs">sandbox.v1.RunArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
cwd is the persisted cwd; empty is the workspace root.<br>

json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.RunResult](#sandbox-v1-runresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cursor</td>
<td>int64</td>
<td><pre>
cursor follows the last byte Run read.<br>

json_name: cursor
go_name: Cursor</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
cwd is the persisted cwd this command leaves.<br>

json_name: cwd
go_name: Cwd</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
output is stdout and stderr merged, its middle elided past a cap, ending
in a status line.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>process</td>
<td>string</td>
<td><pre>
json_name: process
go_name: Process</pre></td>
</tr><tr>
<td>state</td>
<td><a href="#execd-v1-state">execd.v1.State</a></td>
<td><pre>
json_name: state
go_name: State</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>heartbeat_timeout</td><td>30 seconds</td></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>10 minutes</td></tr>
</table>

---
<a name="sandbox-v1-send-activity"></a>
### sandbox.v1.Send



**Input:** [sandbox.v1.SendInput](#sandbox-v1-sendinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-sendargs">sandbox.v1.SendArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>since</td>
<td>int64</td>
<td><pre>
since is the agent's cursor.<br>

json_name: since
go_name: Since</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.OutputResult](#sandbox-v1-outputresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cursor</td>
<td>int64</td>
<td><pre>
cursor follows the last byte read.<br>

json_name: cursor
go_name: Cursor</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
output ends in a status line.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>state</td>
<td><a href="#execd-v1-state">execd.v1.State</a></td>
<td><pre>
json_name: state
go_name: State</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>heartbeat_timeout</td><td>30 seconds</td></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>10 minutes</td></tr>
</table>

---
<a name="sandbox-v1-stop-activity"></a>
### sandbox.v1.Stop



**Input:** [sandbox.v1.StopArgs](#sandbox-v1-stopargs)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>process</td>
<td>string</td>
<td><pre>
json_name: process
go_name: Process</pre></td>
</tr><tr>
<td>signal</td>
<td>string</td>
<td><pre>
signal is interrupt, term or kill; empty is term, which escalates to kill
past a grace.<br>

json_name: signal
go_name: Signal</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.StopResult](#sandbox-v1-stopresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>output</td>
<td>string</td>
<td><pre>
output is the status line.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>state</td>
<td><a href="#execd-v1-state">execd.v1.State</a></td>
<td><pre>
json_name: state
go_name: State</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

<a name="sandbox-v1-filetransfers"></a>
## sandbox.v1.FileTransfers

<pre>
FileTransfers moves whole files for workflow code, which reaches a sandbox
through a Handle; no tool wraps them. A relative path is under /workspace.
PutFile and GetFile carry the bytes, and refuse a file over 1 MiB, never
cut; Fetch and Deposit move a larger one by a URL Grant mints, so history
holds only the URL, key, digest and size.
</pre>

<a name="sandbox-v1-filetransfers-activities"></a>
### Activities

---
<a name="sandbox-v1-deposit-activity"></a>
### sandbox.v1.Deposit

<pre>
Deposit uploads path whole to url.
</pre>

**Input:** [sandbox.v1.DepositInput](#sandbox-v1-depositinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>url</td>
<td>string</td>
<td><pre>
url is a Grant's, at GRANT_ACCESS_WRITE, for key.<br>

json_name: url
go_name: Url</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.DepositResult](#sandbox-v1-depositresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>sha256</td>
<td>string</td>
<td><pre>
sha256 is in lowercase hex.<br>

json_name: sha256
go_name: Sha256</pre></td>
</tr><tr>
<td>size</td>
<td>uint64</td>
<td><pre>
json_name: size
go_name: Size</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>heartbeat_timeout</td><td>30 seconds</td></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>10 minutes</td></tr>
</table>

---
<a name="sandbox-v1-fetch-activity"></a>
### sandbox.v1.Fetch

<pre>
Fetch streams the object at url to a file beside path, and renames it
over path once its size and sha256 match, making path's parents.
</pre>

**Input:** [sandbox.v1.FetchInput](#sandbox-v1-fetchinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>sha256</td>
<td>string</td>
<td><pre>
sha256 is the object's digest, in lowercase hex.<br>

json_name: sha256
go_name: Sha256</pre></td>
</tr><tr>
<td>size</td>
<td>uint64</td>
<td><pre>
json_name: size
go_name: Size</pre></td>
</tr><tr>
<td>url</td>
<td>string</td>
<td><pre>
url is a Grant's, at GRANT_ACCESS_READ.<br>

json_name: url
go_name: Url</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.FetchResult](#sandbox-v1-fetchresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>heartbeat_timeout</td><td>30 seconds</td></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>10 minutes</td></tr>
</table>

---
<a name="sandbox-v1-getfile-activity"></a>
### sandbox.v1.GetFile

<pre>
GetFile reads path whole.
</pre>

**Input:** [sandbox.v1.GetFileInput](#sandbox-v1-getfileinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.GetFileResult](#sandbox-v1-getfileresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>data</td>
<td>bytes</td>
<td><pre>
json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

---
<a name="sandbox-v1-putfile-activity"></a>
### sandbox.v1.PutFile

<pre>
PutFile writes data over path, making its parents.
</pre>

**Input:** [sandbox.v1.PutFileInput](#sandbox-v1-putfileinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>data</td>
<td>bytes</td>
<td><pre>
json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.PutFileResult](#sandbox-v1-putfileresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

<a name="sandbox-v1-files"></a>
## sandbox.v1.Files

<pre>
Files is the Filesystem toolset, run by the sandbox's sidecar worker.
Callers route each call to the sandbox's own queue, "sandbox-{sandboxId}".
Each input carries the persisted cwd, empty at the workspace root, against
which a path resolves; an empty path is the cwd. Each result's output ends
in a status line, and its path is absolute.
</pre>

<a name="sandbox-v1-files-activities"></a>
### Activities

---
<a name="sandbox-v1-edit-activity"></a>
### sandbox.v1.Edit



**Input:** [sandbox.v1.EditInput](#sandbox-v1-editinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-editargs">sandbox.v1.EditArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.EditResult](#sandbox-v1-editresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>output</td>
<td>string</td>
<td><pre>
output is a unified diff of the change.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>replaced</td>
<td>uint32</td>
<td><pre>
json_name: replaced
go_name: Replaced</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>heartbeat_timeout</td><td>30 seconds</td></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

---
<a name="sandbox-v1-list-activity"></a>
### sandbox.v1.List



**Input:** [sandbox.v1.ListInput](#sandbox-v1-listinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-listargs">sandbox.v1.ListArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.ListResult](#sandbox-v1-listresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>entries</td>
<td>uint32</td>
<td><pre>
entries counts every entry found, those cut from output too.<br>

json_name: entries
go_name: Entries</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

---
<a name="sandbox-v1-read-activity"></a>
### sandbox.v1.Read



**Input:** [sandbox.v1.ReadInput](#sandbox-v1-readinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-readargs">sandbox.v1.ReadArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr><tr>
<td>image_budget_held</td>
<td>uint32</td>
<td><pre>
image_budget_held is the base64 bytes of images the caller's context
holds; an image read is scaled to fit what is left of the budget.<br>

json_name: imageBudgetHeld
go_name: ImageBudgetHeld</pre></td>
</tr><tr>
<td>image_limits</td>
<td><a href="#sandbox-v1-imagelimits">sandbox.v1.ImageLimits</a></td>
<td><pre>
image_limits are the model's; an image read is scaled to them.<br>

json_name: imageLimits
go_name: ImageLimits</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.ReadResult](#sandbox-v1-readresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>image</td>
<td><a href="#sandbox-v1-image">sandbox.v1.Image</a></td>
<td><pre>
image is set for an image or a PDF page.<br>

json_name: image
go_name: Image</pre></td>
</tr><tr>
<td>kind</td>
<td><a href="#sandbox-v1-readkind">sandbox.v1.ReadKind</a></td>
<td><pre>
kind is the file's, judged from its head; it is never unspecified.<br>

json_name: kind
go_name: Kind</pre></td>
</tr><tr>
<td>lines</td>
<td><a href="#sandbox-v1-lines">sandbox.v1.Lines</a></td>
<td><pre>
json_name: lines
go_name: Lines</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>pages</td>
<td>uint32</td>
<td><pre>
pages is the page count of a PDF, and zero otherwise.<br>

json_name: pages
go_name: Pages</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

---
<a name="sandbox-v1-search-activity"></a>
### sandbox.v1.Search



**Input:** [sandbox.v1.SearchInput](#sandbox-v1-searchinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-searchargs">sandbox.v1.SearchArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.SearchResult](#sandbox-v1-searchresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>files</td>
<td>uint32</td>
<td><pre>
files counts the files holding a match.<br>

json_name: files
go_name: Files</pre></td>
</tr><tr>
<td>matches</td>
<td>uint32</td>
<td><pre>
json_name: matches
go_name: Matches</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

---
<a name="sandbox-v1-write-activity"></a>
### sandbox.v1.Write



**Input:** [sandbox.v1.WriteInput](#sandbox-v1-writeinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-writeargs">sandbox.v1.WriteArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.WriteResult](#sandbox-v1-writeresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>bytes</td>
<td>uint32</td>
<td><pre>
json_name: bytes
go_name: Bytes</pre></td>
</tr><tr>
<td>created</td>
<td>bool</td>
<td><pre>
json_name: created
go_name: Created</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>1 minute</td></tr>
</table>

<a name="sandbox-v1-grants"></a>
## sandbox.v1.Grants

<pre>
Grants mints the URLs Fetch and Deposit use. It runs on a worker of the
application's that holds the store's credential, never on a sidecar, which
holds no secret.
</pre>

<a name="sandbox-v1-grants-activities"></a>
### Activities

---
<a name="sandbox-v1-grant-activity"></a>
### sandbox.v1.Grant

<pre>
Grant returns a URL for key alone, at access alone, valid for grant.Expiry.
</pre>

**Input:** [sandbox.v1.GrantInput](#sandbox-v1-grantinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>access</td>
<td><a href="#sandbox-v1-grantaccess">sandbox.v1.GrantAccess</a></td>
<td><pre>
json_name: access
go_name: Access</pre></td>
</tr><tr>
<td>key</td>
<td>string</td>
<td><pre>
key names the object in the store the granting worker holds.<br>

json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>scopes</td>
<td>string</td>
<td><pre>
scopes are the patterns over keys the run's grant reaches at access: key
matches one, or Grant refuses the call. With none, a key-holder that
requires scopes refuses the call, and any other checks the key against no
scope.<br>

json_name: scopes
go_name: Scopes</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.GrantResult](#sandbox-v1-grantresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>scoped</td>
<td>bool</td>
<td><pre>
scoped holds where Grant checked key against the input's scopes.<br>

json_name: scoped
go_name: Scoped</pre></td>
</tr><tr>
<td>url</td>
<td>string</td>
<td><pre>
json_name: url
go_name: Url</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>30 seconds</td></tr>
</table>

<a name="sandbox-v1-resolvers"></a>
## sandbox.v1.Resolvers

<pre>
Resolvers is the resolver the Data toolset names data through: an
application's map from the references its charters write to objects in the
store Grants mints URLs to. It runs on a worker of the application's beside
Grants, on the queue the Operant definition names, and reads the Operant
that asks from its activity info. A non-retryable ApplicationError refuses
the call, and reaches the model as the tool's error output.
</pre>

<a name="sandbox-v1-resolvers-activities"></a>
### Activities

---
<a name="sandbox-v1-place-activity"></a>
### sandbox.v1.Place

<pre>
Place names the key a deposit of path writes.
</pre>

**Input:** [sandbox.v1.PlaceInput](#sandbox-v1-placeinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
path is the file to deposit, joined to the persisted cwd: absolute, or
relative to /workspace. It is lexical: Place chooses the key, but cannot
confine what Deposit reads, as through a symlink.<br>

json_name: path
go_name: Path</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.PlaceResult](#sandbox-v1-placeresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>30 seconds</td></tr>
</table>

---
<a name="sandbox-v1-resolve-activity"></a>
### sandbox.v1.Resolve

<pre>
Resolve names the object ref is, for a fetch.
</pre>

**Input:** [sandbox.v1.ResolveInput](#sandbox-v1-resolveinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>ref</td>
<td>string</td>
<td><pre>
json_name: ref
go_name: Ref</pre></td>
</tr>
</table>

**Output:** [sandbox.v1.ResolveResult](#sandbox-v1-resolveresult)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>sha256</td>
<td>string</td>
<td><pre>
sha256 is in lowercase hex.<br>

json_name: sha256
go_name: Sha256</pre></td>
</tr><tr>
<td>size</td>
<td>uint64</td>
<td><pre>
json_name: size
go_name: Size</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>retry_policy.max_attempts</td><td>3</td></tr>
<tr><td>schedule_to_start_timeout</td><td>1 minute</td></tr>
<tr><td>start_to_close_timeout</td><td>30 seconds</td></tr>
</table>

<a name="sandbox-v1-sandboxes"></a>
## sandbox.v1.Sandboxes

<pre>
Sandboxes is the provider boundary. Holders reach it only through the
Request, LeaseRequest and LeaseRelease signals and their tool calls on the
sandbox's own queue; it answers with SandboxAssign, SandboxLeaseGrant and
SandboxLeaseDeny, which each holder handles.
</pre>

**Options:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>task_queue</td><td>sandboxes</td></tr>
</table>

<a name="sandbox-v1-sandboxes-workflows"></a>
### Workflows

---
<a name="sandbox-v1-readwritesandbox-workflow"></a>
### sandbox.v1.ReadWriteSandbox

<pre>
ReadWriteSandbox is a Sandbox whose reads share the sandbox. Requests are
granted first in first out: a read beside live reads, a write when no
lease is live. A holder's request renews its lease in the mode it holds,
even while a write waits.
</pre>

**Input:** [sandbox.v1.SandboxInput](#sandbox-v1-sandboxinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>sandbox_id</td>
<td>string</td>
<td><pre>
json_name: sandboxId
go_name: SandboxId</pre></td>
</tr><tr>
<td>spec</td>
<td><a href="#sandbox-v1-typespec">sandbox.v1.TypeSpec</a></td>
<td><pre>
spec is type_name as the orchestrator resolved it. A sandbox started
without one resolves type_name from its worker's types.<br>

json_name: spec
go_name: Spec</pre></td>
</tr><tr>
<td>type_name</td>
<td>string</td>
<td><pre>
json_name: typeName
go_name: TypeName</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>id</td><td><pre><code>sandbox/${! sandboxId }</code></pre></td></tr>
<tr><td>id_reuse_policy</td><td><pre><code>WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED</code></pre></td></tr>
</table>

**Queries:**

<table>
<tr><th>Query</th></tr>
<tr><td><a href="#sandbox-v1-sandboxes-getleases-query">sandbox.v1.Sandboxes.GetLeases</a></td></tr>
</table>

**Signals:**

<table>
<tr><th>Signal</th><th>Start</th></tr>
<tr><td><a href="#sandbox-v1-sandboxes-leaserelease-signal">sandbox.v1.Sandboxes.LeaseRelease</a></td><td>false</td></tr>
<tr><td><a href="#sandbox-v1-sandboxes-leaserequest-signal">sandbox.v1.Sandboxes.LeaseRequest</a></td><td>false</td></tr>
</table>

---
<a name="sandbox-v1-sandbox-workflow"></a>
### sandbox.v1.Sandbox

<pre>
Sandbox is the sole authority over one sandbox's pods. They are created
immediately, ownerless, and live until grace past the latest lease, or
grace past ready if no lease ever arrives. If creation fails it deletes
whatever it made and fails. Its lease is exclusive: once its pods are
ready, a request is granted write when no live lease exists or the
requester owns it, and denied otherwise.
</pre>

**Input:** [sandbox.v1.SandboxInput](#sandbox-v1-sandboxinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>sandbox_id</td>
<td>string</td>
<td><pre>
json_name: sandboxId
go_name: SandboxId</pre></td>
</tr><tr>
<td>spec</td>
<td><a href="#sandbox-v1-typespec">sandbox.v1.TypeSpec</a></td>
<td><pre>
spec is type_name as the orchestrator resolved it. A sandbox started
without one resolves type_name from its worker's types.<br>

json_name: spec
go_name: Spec</pre></td>
</tr><tr>
<td>type_name</td>
<td>string</td>
<td><pre>
json_name: typeName
go_name: TypeName</pre></td>
</tr>
</table>

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>id</td><td><pre><code>sandbox/${! sandboxId }</code></pre></td></tr>
<tr><td>id_reuse_policy</td><td><pre><code>WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED</code></pre></td></tr>
</table>

**Queries:**

<table>
<tr><th>Query</th></tr>
<tr><td><a href="#sandbox-v1-sandboxes-getlease-query">sandbox.v1.Sandboxes.GetLease</a></td></tr>
</table>

**Signals:**

<table>
<tr><th>Signal</th><th>Start</th></tr>
<tr><td><a href="#sandbox-v1-sandboxes-leaserelease-signal">sandbox.v1.Sandboxes.LeaseRelease</a></td><td>false</td></tr>
<tr><td><a href="#sandbox-v1-sandboxes-leaserequest-signal">sandbox.v1.Sandboxes.LeaseRequest</a></td><td>false</td></tr>
</table>

---
<a name="sandbox-v1-sandboxorchestrator-workflow"></a>
### sandbox.v1.SandboxOrchestrator

**Defaults:**

<table>
<tr><th>Name</th><th>Value</th></tr>
<tr><td>id</td><td><pre><code>sandboxes</code></pre></td></tr>
<tr><td>id_reuse_policy</td><td><pre><code>WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED</code></pre></td></tr>
<tr><td>workflow_id_conflict_policy</td><td><code>WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING</code></td></tr>
</table>

**Signals:**

<table>
<tr><th>Signal</th><th>Start</th></tr>
<tr><td><a href="#sandbox-v1-sandboxes-request-signal">sandbox.v1.Sandboxes.Request</a></td><td>false</td></tr>
</table>

<a name="sandbox-v1-sandboxes-queries"></a>
### Queries

---
<a name="sandbox-v1-sandboxes-getlease-query"></a>
### sandbox.v1.Sandboxes.GetLease



**Output:** [sandbox.v1.GetLeaseOutput](#sandbox-v1-getleaseoutput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>lease</td>
<td><a href="#sandbox-v1-lease">sandbox.v1.Lease</a></td>
<td><pre>
json_name: lease
go_name: Lease</pre></td>
</tr>
</table>

---
<a name="sandbox-v1-sandboxes-getleases-query"></a>
### sandbox.v1.Sandboxes.GetLeases



**Output:** [sandbox.v1.GetLeasesOutput](#sandbox-v1-getleasesoutput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>leases</td>
<td><a href="#sandbox-v1-lease">sandbox.v1.Lease</a></td>
<td><pre>
json_name: leases
go_name: Leases</pre></td>
</tr>
</table>

<a name="sandbox-v1-sandboxes-signals"></a>
### Signals

---
<a name="sandbox-v1-sandboxes-leaserelease-signal"></a>
### sandbox.v1.Sandboxes.LeaseRelease



**Input:** [sandbox.v1.LeaseReleaseInput](#sandbox-v1-leasereleaseinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>requester</td>
<td><a href="#sandbox-v1-identity">sandbox.v1.Identity</a></td>
<td><pre>
json_name: requester
go_name: Requester</pre></td>
</tr>
</table>

---
<a name="sandbox-v1-sandboxes-leaserequest-signal"></a>
### sandbox.v1.Sandboxes.LeaseRequest

<pre>
LeaseRequest serves acquire and extend alike.
</pre>

**Input:** [sandbox.v1.LeaseRequestInput](#sandbox-v1-leaserequestinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>mode</td>
<td><a href="#sandbox-v1-mode">sandbox.v1.Mode</a></td>
<td><pre>
json_name: mode
go_name: Mode</pre></td>
</tr><tr>
<td>requester</td>
<td><a href="#sandbox-v1-identity">sandbox.v1.Identity</a></td>
<td><pre>
json_name: requester
go_name: Requester</pre></td>
</tr>
</table>

---
<a name="sandbox-v1-sandboxes-request-signal"></a>
### sandbox.v1.Sandboxes.Request

<pre>
Request asks for a new sandbox, denied when the worker does not list its
type, or the type does not serve a toolset it names.
</pre>

**Input:** [sandbox.v1.RequestInput](#sandbox-v1-requestinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>kind</td>
<td><a href="#sandbox-v1-kind">sandbox.v1.Kind</a></td>
<td><pre>
json_name: kind
go_name: Kind</pre></td>
</tr><tr>
<td>requester</td>
<td><a href="#sandbox-v1-identity">sandbox.v1.Identity</a></td>
<td><pre>
json_name: requester
go_name: Requester</pre></td>
</tr><tr>
<td>toolsets</td>
<td>string</td>
<td><pre>
toolsets names those the requester offers; empty is unchecked.<br>

json_name: toolsets
go_name: Toolsets</pre></td>
</tr><tr>
<td>type_name</td>
<td>string</td>
<td><pre>
type_name is a type the sandboxes worker serves; unset is container.<br>

json_name: typeName
go_name: TypeName</pre></td>
</tr>
</table>

---
<a name="sandbox-v1-sandboxes-sandboxassign-signal"></a>
### sandbox.v1.Sandboxes.SandboxAssign



**Input:** [sandbox.v1.SandboxAssignInput](#sandbox-v1-sandboxassigninput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>sandbox_id</td>
<td>string</td>
<td><pre>
json_name: sandboxId
go_name: SandboxId</pre></td>
</tr>
</table>

---
<a name="sandbox-v1-sandboxes-sandboxleasedeny-signal"></a>
### sandbox.v1.Sandboxes.SandboxLeaseDeny



**Input:** [sandbox.v1.SandboxLeaseDenyInput](#sandbox-v1-sandboxleasedenyinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cause</td>
<td><a href="#sandbox-v1-denycause">sandbox.v1.DenyCause</a></td>
<td><pre>
json_name: cause
go_name: Cause</pre></td>
</tr><tr>
<td>reason</td>
<td>string</td>
<td><pre>
json_name: reason
go_name: Reason</pre></td>
</tr><tr>
<td>sandbox_id</td>
<td>string</td>
<td><pre>
sandbox_id is the sandbox denied, unset from the orchestrator, which
assigned none.<br>

json_name: sandboxId
go_name: SandboxId</pre></td>
</tr>
</table>

---
<a name="sandbox-v1-sandboxes-sandboxleasegrant-signal"></a>
### sandbox.v1.Sandboxes.SandboxLeaseGrant



**Input:** [sandbox.v1.SandboxLeaseGrantInput](#sandbox-v1-sandboxleasegrantinput)

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>lease</td>
<td><a href="#sandbox-v1-lease">sandbox.v1.Lease</a></td>
<td><pre>
json_name: lease
go_name: Lease</pre></td>
</tr>
</table>

<a name="sandbox-v1-messages"></a>
## Messages

<a name="sandbox-v1-denycause"></a>
### sandbox.v1.DenyCause

<pre>
DenyCause is why a holder was denied.
</pre>

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>DENY_CAUSE_UNSPECIFIED</td>
<td><pre>
The sandbox sent no cause.
</pre></td>
</tr><tr>
<td>DENY_CAUSE_NOT_SEALED</td>
<td><pre>
The sealed sandbox's probe got out, so it was torn down.
</pre></td>
</tr><tr>
<td>DENY_CAUSE_TYPE_NOT_SERVED</td>
<td><pre>
The sandboxes worker serves no such type.
</pre></td>
</tr><tr>
<td>DENY_CAUSE_SANDBOX_CLOSED</td>
<td></td>
</tr><tr>
<td>DENY_CAUSE_START_FAILED</td>
<td></td>
</tr><tr>
<td>DENY_CAUSE_LEASED</td>
<td></td>
</tr><tr>
<td>DENY_CAUSE_TOOLSET_NOT_SERVED</td>
<td><pre>
The type lacks a toolset the Request names.
</pre></td>
</tr>
</table>

<a name="sandbox-v1-depositinput"></a>
### sandbox.v1.DepositInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>url</td>
<td>string</td>
<td><pre>
url is a Grant's, at GRANT_ACCESS_WRITE, for key.<br>

json_name: url
go_name: Url</pre></td>
</tr>
</table>



<a name="sandbox-v1-depositresult"></a>
### sandbox.v1.DepositResult

<pre>
DepositResult is the object Deposit wrote, as a later Fetch names it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>sha256</td>
<td>string</td>
<td><pre>
sha256 is in lowercase hex.<br>

json_name: sha256
go_name: Sha256</pre></td>
</tr><tr>
<td>size</td>
<td>uint64</td>
<td><pre>
json_name: size
go_name: Size</pre></td>
</tr>
</table>



<a name="sandbox-v1-editargs"></a>
### sandbox.v1.EditArgs

<pre>
EditArgs is edit's call as the model makes it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>all</td>
<td>bool</td>
<td><pre>
all replaces every match; without it, old must match exactly once.<br>

json_name: all
go_name: All</pre></td>
</tr><tr>
<td>new</td>
<td>string</td>
<td><pre>
json_name: new
go_name: New</pre></td>
</tr><tr>
<td>old</td>
<td>string</td>
<td><pre>
json_name: old
go_name: Old</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-editinput"></a>
### sandbox.v1.EditInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-editargs">sandbox.v1.EditArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>



<a name="sandbox-v1-editresult"></a>
### sandbox.v1.EditResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>output</td>
<td>string</td>
<td><pre>
output is a unified diff of the change.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>replaced</td>
<td>uint32</td>
<td><pre>
json_name: replaced
go_name: Replaced</pre></td>
</tr>
</table>



<a name="sandbox-v1-fetchinput"></a>
### sandbox.v1.FetchInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>sha256</td>
<td>string</td>
<td><pre>
sha256 is the object's digest, in lowercase hex.<br>

json_name: sha256
go_name: Sha256</pre></td>
</tr><tr>
<td>size</td>
<td>uint64</td>
<td><pre>
json_name: size
go_name: Size</pre></td>
</tr><tr>
<td>url</td>
<td>string</td>
<td><pre>
url is a Grant's, at GRANT_ACCESS_READ.<br>

json_name: url
go_name: Url</pre></td>
</tr>
</table>



<a name="sandbox-v1-fetchresult"></a>
### sandbox.v1.FetchResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-getfileinput"></a>
### sandbox.v1.GetFileInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-getfileresult"></a>
### sandbox.v1.GetFileResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>data</td>
<td>bytes</td>
<td><pre>
json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-getleaseoutput"></a>
### sandbox.v1.GetLeaseOutput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>lease</td>
<td><a href="#sandbox-v1-lease">sandbox.v1.Lease</a></td>
<td><pre>
json_name: lease
go_name: Lease</pre></td>
</tr>
</table>



<a name="sandbox-v1-getleasesoutput"></a>
### sandbox.v1.GetLeasesOutput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>leases</td>
<td><a href="#sandbox-v1-lease">sandbox.v1.Lease</a></td>
<td><pre>
json_name: leases
go_name: Leases</pre></td>
</tr>
</table>



<a name="sandbox-v1-grantaccess"></a>
### sandbox.v1.GrantAccess

<pre>
GrantAccess is what a URL Grant mints may do to its object.
</pre>

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>GRANT_ACCESS_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>GRANT_ACCESS_READ</td>
<td><pre>
GRANT_ACCESS_READ is a GET, for Fetch.
</pre></td>
</tr><tr>
<td>GRANT_ACCESS_WRITE</td>
<td><pre>
GRANT_ACCESS_WRITE is a PUT, for Deposit.
</pre></td>
</tr>
</table>

<a name="sandbox-v1-grantinput"></a>
### sandbox.v1.GrantInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>access</td>
<td><a href="#sandbox-v1-grantaccess">sandbox.v1.GrantAccess</a></td>
<td><pre>
json_name: access
go_name: Access</pre></td>
</tr><tr>
<td>key</td>
<td>string</td>
<td><pre>
key names the object in the store the granting worker holds.<br>

json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>scopes</td>
<td>string</td>
<td><pre>
scopes are the patterns over keys the run's grant reaches at access: key
matches one, or Grant refuses the call. With none, a key-holder that
requires scopes refuses the call, and any other checks the key against no
scope.<br>

json_name: scopes
go_name: Scopes</pre></td>
</tr>
</table>



<a name="sandbox-v1-grantresult"></a>
### sandbox.v1.GrantResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>scoped</td>
<td>bool</td>
<td><pre>
scoped holds where Grant checked key against the input's scopes.<br>

json_name: scoped
go_name: Scoped</pre></td>
</tr><tr>
<td>url</td>
<td>string</td>
<td><pre>
json_name: url
go_name: Url</pre></td>
</tr>
</table>



<a name="sandbox-v1-identity"></a>
### sandbox.v1.Identity

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>workflow_id</td>
<td>string</td>
<td><pre>
json_name: workflowId
go_name: WorkflowId</pre></td>
</tr>
</table>



<a name="sandbox-v1-image"></a>
### sandbox.v1.Image

<pre>
Image is a picture as the model takes it in, within its ImageLimits.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>data</td>
<td>bytes</td>
<td><pre>
json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>height</td>
<td>uint32</td>
<td><pre>
json_name: height
go_name: Height</pre></td>
</tr><tr>
<td>media_type</td>
<td>string</td>
<td><pre>
media_type is image/png, image/jpeg, image/gif or image/webp.<br>

json_name: mediaType
go_name: MediaType</pre></td>
</tr><tr>
<td>width</td>
<td>uint32</td>
<td><pre>
width and height are in pixels, as of data.<br>

json_name: width
go_name: Width</pre></td>
</tr>
</table>



<a name="sandbox-v1-imagelimits"></a>
### sandbox.v1.ImageLimits

<pre>
ImageLimits bound an image the model takes in: its long edge in pixels, and
its visual tokens, ceil(width/28) x ceil(height/28). A zero field is its
standard-tier value, 1568 for each.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>long_edge</td>
<td>uint32</td>
<td><pre>
json_name: longEdge
go_name: LongEdge</pre></td>
</tr><tr>
<td>visual_tokens</td>
<td>uint32</td>
<td><pre>
json_name: visualTokens
go_name: VisualTokens</pre></td>
</tr>
</table>



<a name="sandbox-v1-kind"></a>
### sandbox.v1.Kind

<pre>
Kind is the sandbox a Request asks for; unset is exclusive.
</pre>

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>KIND_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>KIND_READ_WRITE</td>
<td></td>
</tr>
</table>

<a name="sandbox-v1-lease"></a>
### sandbox.v1.Lease

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>expiry</td>
<td><a href="#google-protobuf-timestamp">google.protobuf.Timestamp</a></td>
<td><pre>
json_name: expiry
go_name: Expiry</pre></td>
</tr><tr>
<td>mode</td>
<td><a href="#sandbox-v1-mode">sandbox.v1.Mode</a></td>
<td><pre>
json_name: mode
go_name: Mode</pre></td>
</tr><tr>
<td>owner</td>
<td><a href="#sandbox-v1-identity">sandbox.v1.Identity</a></td>
<td><pre>
json_name: owner
go_name: Owner</pre></td>
</tr><tr>
<td>renew_before</td>
<td><a href="#google-protobuf-duration">google.protobuf.Duration</a></td>
<td><pre>
renew_before is how long before expiry a holder should ask again.<br>

json_name: renewBefore
go_name: RenewBefore</pre></td>
</tr><tr>
<td>sandbox_id</td>
<td>string</td>
<td><pre>
json_name: sandboxId
go_name: SandboxId</pre></td>
</tr><tr>
<td>task_queue</td>
<td>string</td>
<td><pre>
task_queue is where the holder sends its tool calls.<br>

json_name: taskQueue
go_name: TaskQueue</pre></td>
</tr>
</table>



<a name="sandbox-v1-leasereleaseinput"></a>
### sandbox.v1.LeaseReleaseInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>requester</td>
<td><a href="#sandbox-v1-identity">sandbox.v1.Identity</a></td>
<td><pre>
json_name: requester
go_name: Requester</pre></td>
</tr>
</table>



<a name="sandbox-v1-leaserequestinput"></a>
### sandbox.v1.LeaseRequestInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>mode</td>
<td><a href="#sandbox-v1-mode">sandbox.v1.Mode</a></td>
<td><pre>
json_name: mode
go_name: Mode</pre></td>
</tr><tr>
<td>requester</td>
<td><a href="#sandbox-v1-identity">sandbox.v1.Identity</a></td>
<td><pre>
json_name: requester
go_name: Requester</pre></td>
</tr>
</table>



<a name="sandbox-v1-lines"></a>
### sandbox.v1.Lines

<pre>
Lines are the first and last lines read, and the file's total.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>first</td>
<td>uint32</td>
<td><pre>
json_name: first
go_name: First</pre></td>
</tr><tr>
<td>last</td>
<td>uint32</td>
<td><pre>
json_name: last
go_name: Last</pre></td>
</tr><tr>
<td>total</td>
<td>uint32</td>
<td><pre>
json_name: total
go_name: Total</pre></td>
</tr>
</table>



<a name="sandbox-v1-listargs"></a>
### sandbox.v1.ListArgs

<pre>
ListArgs is list's call as the model makes it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>depth</td>
<td>uint32</td>
<td><pre>
depth 0 is 1.<br>

json_name: depth
go_name: Depth</pre></td>
</tr><tr>
<td>glob</td>
<td>string</td>
<td><pre>
glob matches an entry's name.<br>

json_name: glob
go_name: Glob</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-listinput"></a>
### sandbox.v1.ListInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-listargs">sandbox.v1.ListArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>



<a name="sandbox-v1-listresult"></a>
### sandbox.v1.ListResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>entries</td>
<td>uint32</td>
<td><pre>
entries counts every entry found, those cut from output too.<br>

json_name: entries
go_name: Entries</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>



<a name="sandbox-v1-mode"></a>
### sandbox.v1.Mode

<pre>
Mode is a lease's access; a request leaving it unset asks for write.
</pre>

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>MODE_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>MODE_READ</td>
<td></td>
</tr><tr>
<td>MODE_WRITE</td>
<td></td>
</tr>
</table>

<a name="sandbox-v1-outputargs"></a>
### sandbox.v1.OutputArgs

<pre>
OutputArgs is output's call as the model makes it, wait in seconds.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>process</td>
<td>string</td>
<td><pre>
json_name: process
go_name: Process</pre></td>
</tr><tr>
<td>since</td>
<td>int64</td>
<td><pre>
since replaces the agent's cursor.<br>

json_name: since
go_name: Since</pre></td>
</tr><tr>
<td>tail</td>
<td>uint32</td>
<td><pre>
tail reads the last tail lines; 0 is unset.<br>

json_name: tail
go_name: Tail</pre></td>
</tr><tr>
<td>wait</td>
<td>uint32</td>
<td><pre>
wait returns early on output past the agent's cursor, or an end; it is cut
to the activity's deadline.<br>

json_name: wait
go_name: Wait</pre></td>
</tr>
</table>



<a name="sandbox-v1-outputinput"></a>
### sandbox.v1.OutputInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-outputargs">sandbox.v1.OutputArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>since</td>
<td>int64</td>
<td><pre>
since is the agent's cursor.<br>

json_name: since
go_name: Since</pre></td>
</tr>
</table>



<a name="sandbox-v1-outputresult"></a>
### sandbox.v1.OutputResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cursor</td>
<td>int64</td>
<td><pre>
cursor follows the last byte read.<br>

json_name: cursor
go_name: Cursor</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
output ends in a status line.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>state</td>
<td><a href="#execd-v1-state">execd.v1.State</a></td>
<td><pre>
json_name: state
go_name: State</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>



<a name="sandbox-v1-placeinput"></a>
### sandbox.v1.PlaceInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
path is the file to deposit, joined to the persisted cwd: absolute, or
relative to /workspace. It is lexical: Place chooses the key, but cannot
confine what Deposit reads, as through a symlink.<br>

json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-placeresult"></a>
### sandbox.v1.PlaceResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr>
</table>



<a name="sandbox-v1-processesresult"></a>
### sandbox.v1.ProcessesResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>output</td>
<td>string</td>
<td><pre>
output is a line per process.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>processes</td>
<td><a href="#execd-v1-process">execd.v1.Process</a></td>
<td><pre>
processes are the calling agent's, sorted by start time.<br>

json_name: processes
go_name: Processes</pre></td>
</tr>
</table>



<a name="sandbox-v1-putfileinput"></a>
### sandbox.v1.PutFileInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>data</td>
<td>bytes</td>
<td><pre>
json_name: data
go_name: Data</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-putfileresult"></a>
### sandbox.v1.PutFileResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-readargs"></a>
### sandbox.v1.ReadArgs

<pre>
ReadArgs is read's call as the model makes it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>limit</td>
<td>uint32</td>
<td><pre>
limit 0 reads to the end.<br>

json_name: limit
go_name: Limit</pre></td>
</tr><tr>
<td>offset</td>
<td>uint32</td>
<td><pre>
offset is the 1-based first line; 0 is 1.<br>

json_name: offset
go_name: Offset</pre></td>
</tr><tr>
<td>page</td>
<td>uint32</td>
<td><pre>
page is the 1-based page of a PDF; a PDF is read only with it, and
nothing else is read with it.<br>

json_name: page
go_name: Page</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-readinput"></a>
### sandbox.v1.ReadInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-readargs">sandbox.v1.ReadArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr><tr>
<td>image_budget_held</td>
<td>uint32</td>
<td><pre>
image_budget_held is the base64 bytes of images the caller's context
holds; an image read is scaled to fit what is left of the budget.<br>

json_name: imageBudgetHeld
go_name: ImageBudgetHeld</pre></td>
</tr><tr>
<td>image_limits</td>
<td><a href="#sandbox-v1-imagelimits">sandbox.v1.ImageLimits</a></td>
<td><pre>
image_limits are the model's; an image read is scaled to them.<br>

json_name: imageLimits
go_name: ImageLimits</pre></td>
</tr>
</table>



<a name="sandbox-v1-readkind"></a>
### sandbox.v1.ReadKind

<pre>
ReadKind is what read found the file to be.
</pre>

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>READ_KIND_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>READ_KIND_TEXT</td>
<td></td>
</tr><tr>
<td>READ_KIND_IMAGE</td>
<td></td>
</tr><tr>
<td>READ_KIND_PDF</td>
<td><pre>
READ_KIND_PDF is a PDF read at a page, which arrives as its image.
</pre></td>
</tr>
</table>

<a name="sandbox-v1-readresult"></a>
### sandbox.v1.ReadResult

<pre>
ReadResult is a text file's lines, an image, or a PDF page. For an image or
a page, output is the status line alone, lines is unset and truncated false.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>image</td>
<td><a href="#sandbox-v1-image">sandbox.v1.Image</a></td>
<td><pre>
image is set for an image or a PDF page.<br>

json_name: image
go_name: Image</pre></td>
</tr><tr>
<td>kind</td>
<td><a href="#sandbox-v1-readkind">sandbox.v1.ReadKind</a></td>
<td><pre>
kind is the file's, judged from its head; it is never unspecified.<br>

json_name: kind
go_name: Kind</pre></td>
</tr><tr>
<td>lines</td>
<td><a href="#sandbox-v1-lines">sandbox.v1.Lines</a></td>
<td><pre>
json_name: lines
go_name: Lines</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>pages</td>
<td>uint32</td>
<td><pre>
pages is the page count of a PDF, and zero otherwise.<br>

json_name: pages
go_name: Pages</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>



<a name="sandbox-v1-requestinput"></a>
### sandbox.v1.RequestInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>kind</td>
<td><a href="#sandbox-v1-kind">sandbox.v1.Kind</a></td>
<td><pre>
json_name: kind
go_name: Kind</pre></td>
</tr><tr>
<td>requester</td>
<td><a href="#sandbox-v1-identity">sandbox.v1.Identity</a></td>
<td><pre>
json_name: requester
go_name: Requester</pre></td>
</tr><tr>
<td>toolsets</td>
<td>string</td>
<td><pre>
toolsets names those the requester offers; empty is unchecked.<br>

json_name: toolsets
go_name: Toolsets</pre></td>
</tr><tr>
<td>type_name</td>
<td>string</td>
<td><pre>
type_name is a type the sandboxes worker serves; unset is container.<br>

json_name: typeName
go_name: TypeName</pre></td>
</tr>
</table>



<a name="sandbox-v1-resolveinput"></a>
### sandbox.v1.ResolveInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>ref</td>
<td>string</td>
<td><pre>
json_name: ref
go_name: Ref</pre></td>
</tr>
</table>



<a name="sandbox-v1-resolveresult"></a>
### sandbox.v1.ResolveResult

<pre>
ResolveResult is the object a reference names, as Fetch takes it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>sha256</td>
<td>string</td>
<td><pre>
sha256 is in lowercase hex.<br>

json_name: sha256
go_name: Sha256</pre></td>
</tr><tr>
<td>size</td>
<td>uint64</td>
<td><pre>
json_name: size
go_name: Size</pre></td>
</tr>
</table>



<a name="sandbox-v1-runargs"></a>
### sandbox.v1.RunArgs

<pre>
RunArgs is run's call as the model makes it, durations in seconds.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>background</td>
<td>bool</td>
<td><pre>
background returns at once, as wait 0 does.<br>

json_name: background
go_name: Background</pre></td>
</tr><tr>
<td>command</td>
<td>string</td>
<td><pre>
json_name: command
go_name: Command</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
cwd, resolved against the persisted cwd, holds for this command alone.<br>

json_name: cwd
go_name: Cwd</pre></td>
</tr><tr>
<td>env</td>
<td><a href="#sandbox-v1-runargs-enventry">sandbox.v1.RunArgs.EnvEntry</a></td>
<td><pre>
env is added to the sandbox's environment for this command alone.<br>

json_name: env
go_name: Env</pre></td>
</tr><tr>
<td>interactive</td>
<td>bool</td>
<td><pre>
interactive holds stdin open for send.<br>

json_name: interactive
go_name: Interactive</pre></td>
</tr><tr>
<td>timeout</td>
<td>uint32</td>
<td><pre>
timeout kills the process group; 0, or past 3600, is 3600.<br>

json_name: timeout
go_name: Timeout</pre></td>
</tr><tr>
<td>tty</td>
<td>bool</td>
<td><pre>
tty gives the command a terminal, TERM dumb unless env names it, and
implies interactive.<br>

json_name: tty
go_name: Tty</pre></td>
</tr><tr>
<td>wait</td>
<td>uint32</td>
<td><pre>
wait is 30 when unset, and cut to the activity's deadline.<br>

json_name: wait
go_name: Wait</pre></td>
</tr>
</table>



<a name="sandbox-v1-runargs-enventry"></a>
### sandbox.v1.RunArgs.EnvEntry

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>key</td>
<td>string</td>
<td><pre>
json_name: key
go_name: Key</pre></td>
</tr><tr>
<td>value</td>
<td>string</td>
<td><pre>
json_name: value
go_name: Value</pre></td>
</tr>
</table>



<a name="sandbox-v1-runinput"></a>
### sandbox.v1.RunInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-runargs">sandbox.v1.RunArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
cwd is the persisted cwd; empty is the workspace root.<br>

json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>



<a name="sandbox-v1-runresult"></a>
### sandbox.v1.RunResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cursor</td>
<td>int64</td>
<td><pre>
cursor follows the last byte Run read.<br>

json_name: cursor
go_name: Cursor</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
cwd is the persisted cwd this command leaves.<br>

json_name: cwd
go_name: Cwd</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
output is stdout and stderr merged, its middle elided past a cap, ending
in a status line.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>process</td>
<td>string</td>
<td><pre>
json_name: process
go_name: Process</pre></td>
</tr><tr>
<td>state</td>
<td><a href="#execd-v1-state">execd.v1.State</a></td>
<td><pre>
json_name: state
go_name: State</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>



<a name="sandbox-v1-sandboxassigninput"></a>
### sandbox.v1.SandboxAssignInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>sandbox_id</td>
<td>string</td>
<td><pre>
json_name: sandboxId
go_name: SandboxId</pre></td>
</tr>
</table>



<a name="sandbox-v1-sandboxinput"></a>
### sandbox.v1.SandboxInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>sandbox_id</td>
<td>string</td>
<td><pre>
json_name: sandboxId
go_name: SandboxId</pre></td>
</tr><tr>
<td>spec</td>
<td><a href="#sandbox-v1-typespec">sandbox.v1.TypeSpec</a></td>
<td><pre>
spec is type_name as the orchestrator resolved it. A sandbox started
without one resolves type_name from its worker's types.<br>

json_name: spec
go_name: Spec</pre></td>
</tr><tr>
<td>type_name</td>
<td>string</td>
<td><pre>
json_name: typeName
go_name: TypeName</pre></td>
</tr>
</table>



<a name="sandbox-v1-sandboxleasedenyinput"></a>
### sandbox.v1.SandboxLeaseDenyInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>cause</td>
<td><a href="#sandbox-v1-denycause">sandbox.v1.DenyCause</a></td>
<td><pre>
json_name: cause
go_name: Cause</pre></td>
</tr><tr>
<td>reason</td>
<td>string</td>
<td><pre>
json_name: reason
go_name: Reason</pre></td>
</tr><tr>
<td>sandbox_id</td>
<td>string</td>
<td><pre>
sandbox_id is the sandbox denied, unset from the orchestrator, which
assigned none.<br>

json_name: sandboxId
go_name: SandboxId</pre></td>
</tr>
</table>



<a name="sandbox-v1-sandboxleasegrantinput"></a>
### sandbox.v1.SandboxLeaseGrantInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>lease</td>
<td><a href="#sandbox-v1-lease">sandbox.v1.Lease</a></td>
<td><pre>
json_name: lease
go_name: Lease</pre></td>
</tr>
</table>



<a name="sandbox-v1-searchargs"></a>
### sandbox.v1.SearchArgs

<pre>
SearchArgs is search's call as the model makes it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>context</td>
<td>uint32</td>
<td><pre>
context counts the lines shown before and after each match.<br>

json_name: context
go_name: Context</pre></td>
</tr><tr>
<td>glob</td>
<td>string</td>
<td><pre>
glob matches a file's name.<br>

json_name: glob
go_name: Glob</pre></td>
</tr><tr>
<td>ignore_case</td>
<td>bool</td>
<td><pre>
json_name: ignoreCase
go_name: IgnoreCase</pre></td>
</tr><tr>
<td>literal</td>
<td>bool</td>
<td><pre>
json_name: literal
go_name: Literal</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr><tr>
<td>pattern</td>
<td>string</td>
<td><pre>
pattern is PCRE, or plain text when literal.<br>

json_name: pattern
go_name: Pattern</pre></td>
</tr>
</table>



<a name="sandbox-v1-searchinput"></a>
### sandbox.v1.SearchInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-searchargs">sandbox.v1.SearchArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>



<a name="sandbox-v1-searchresult"></a>
### sandbox.v1.SearchResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>files</td>
<td>uint32</td>
<td><pre>
files counts the files holding a match.<br>

json_name: files
go_name: Files</pre></td>
</tr><tr>
<td>matches</td>
<td>uint32</td>
<td><pre>
json_name: matches
go_name: Matches</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>truncated</td>
<td>bool</td>
<td><pre>
json_name: truncated
go_name: Truncated</pre></td>
</tr>
</table>



<a name="sandbox-v1-sendargs"></a>
### sandbox.v1.SendArgs

<pre>
SendArgs is send's call as the model makes it, wait in seconds.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>eof</td>
<td>bool</td>
<td><pre>
eof closes stdin after input; on a terminal it types Ctrl-D.<br>

json_name: eof
go_name: Eof</pre></td>
</tr><tr>
<td>input</td>
<td>string</td>
<td><pre>
input is written as given, no newline added.<br>

json_name: input
go_name: Input</pre></td>
</tr><tr>
<td>process</td>
<td>string</td>
<td><pre>
json_name: process
go_name: Process</pre></td>
</tr><tr>
<td>wait</td>
<td>uint32</td>
<td><pre>
wait returns early only at an end; it is cut to the activity's deadline.<br>

json_name: wait
go_name: Wait</pre></td>
</tr>
</table>



<a name="sandbox-v1-sendinput"></a>
### sandbox.v1.SendInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-sendargs">sandbox.v1.SendArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>since</td>
<td>int64</td>
<td><pre>
since is the agent's cursor.<br>

json_name: since
go_name: Since</pre></td>
</tr>
</table>



<a name="sandbox-v1-stopargs"></a>
### sandbox.v1.StopArgs

<pre>
StopArgs is stop's call as the model makes it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>process</td>
<td>string</td>
<td><pre>
json_name: process
go_name: Process</pre></td>
</tr><tr>
<td>signal</td>
<td>string</td>
<td><pre>
signal is interrupt, term or kill; empty is term, which escalates to kill
past a grace.<br>

json_name: signal
go_name: Signal</pre></td>
</tr>
</table>



<a name="sandbox-v1-stopresult"></a>
### sandbox.v1.StopResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>output</td>
<td>string</td>
<td><pre>
output is the status line.<br>

json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>state</td>
<td><a href="#execd-v1-state">execd.v1.State</a></td>
<td><pre>
json_name: state
go_name: State</pre></td>
</tr>
</table>



<a name="sandbox-v1-typespec"></a>
### sandbox.v1.TypeSpec

<pre>
TypeSpec is a sandbox type. chart names a chart in helm/; an empty sidecar_image is the worker's;
toolsets names those the sidecar serves.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>chart</td>
<td>string</td>
<td><pre>
json_name: chart
go_name: Chart</pre></td>
</tr><tr>
<td>image</td>
<td>string</td>
<td><pre>
json_name: image
go_name: Image</pre></td>
</tr><tr>
<td>sidecar_image</td>
<td>string</td>
<td><pre>
json_name: sidecarImage
go_name: SidecarImage</pre></td>
</tr><tr>
<td>toolsets</td>
<td>string</td>
<td><pre>
json_name: toolsets
go_name: Toolsets</pre></td>
</tr>
</table>



<a name="sandbox-v1-writeargs"></a>
### sandbox.v1.WriteArgs

<pre>
WriteArgs is write's call as the model makes it.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>content</td>
<td>string</td>
<td><pre>
json_name: content
go_name: Content</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>



<a name="sandbox-v1-writeinput"></a>
### sandbox.v1.WriteInput

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>args</td>
<td><a href="#sandbox-v1-writeargs">sandbox.v1.WriteArgs</a></td>
<td><pre>
json_name: args
go_name: Args</pre></td>
</tr><tr>
<td>cwd</td>
<td>string</td>
<td><pre>
json_name: cwd
go_name: Cwd</pre></td>
</tr>
</table>



<a name="sandbox-v1-writeresult"></a>
### sandbox.v1.WriteResult

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>bytes</td>
<td>uint32</td>
<td><pre>
json_name: bytes
go_name: Bytes</pre></td>
</tr><tr>
<td>created</td>
<td>bool</td>
<td><pre>
json_name: created
go_name: Created</pre></td>
</tr><tr>
<td>output</td>
<td>string</td>
<td><pre>
json_name: output
go_name: Output</pre></td>
</tr><tr>
<td>path</td>
<td>string</td>
<td><pre>
json_name: path
go_name: Path</pre></td>
</tr>
</table>




<a name="execd-v1"></a>
# execd.v1

<a name="execd-v1-messages"></a>
## Messages

<a name="execd-v1-process"></a>
### execd.v1.Process

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>end</td>
<td>int64</td>
<td><pre>
end is ReadReply's.<br>

json_name: end
go_name: End</pre></td>
</tr><tr>
<td>ended</td>
<td><a href="#google-protobuf-timestamp">google.protobuf.Timestamp</a></td>
<td><pre>
ended is set once the process has ended.<br>

json_name: ended
go_name: Ended</pre></td>
</tr><tr>
<td>holder</td>
<td>string</td>
<td><pre>
json_name: holder
go_name: Holder</pre></td>
</tr><tr>
<td>label</td>
<td>string</td>
<td><pre>
json_name: label
go_name: Label</pre></td>
</tr><tr>
<td>process</td>
<td>string</td>
<td><pre>
json_name: process
go_name: Process</pre></td>
</tr><tr>
<td>started</td>
<td><a href="#google-protobuf-timestamp">google.protobuf.Timestamp</a></td>
<td><pre>
json_name: started
go_name: Started</pre></td>
</tr><tr>
<td>state</td>
<td><a href="#execd-v1-state">execd.v1.State</a></td>
<td><pre>
json_name: state
go_name: State</pre></td>
</tr>
</table>



<a name="execd-v1-reason"></a>
### execd.v1.Reason

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>REASON_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>REASON_STOP</td>
<td></td>
</tr><tr>
<td>REASON_TIMEOUT</td>
<td></td>
</tr>
</table>

<a name="execd-v1-state"></a>
### execd.v1.State

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>exit</td>
<td>int32</td>
<td><pre>
exit is the exit code of an exited process, or of a faulted one where
execd observed it.<br>

json_name: exit
go_name: Exit</pre></td>
</tr><tr>
<td>reason</td>
<td><a href="#execd-v1-reason">execd.v1.Reason</a></td>
<td><pre>
reason is why execd signalled the process group before the process
ended, if it did: STOP for a SignalRequest, TIMEOUT for spawn's timeout.<br>

json_name: reason
go_name: Reason</pre></td>
</tr><tr>
<td>signal</td>
<td>string</td>
<td><pre>
signal names the signal that ended a signaled process, or a faulted one
where execd observed it.<br>

json_name: signal
go_name: Signal</pre></td>
</tr><tr>
<td>status</td>
<td><a href="#execd-v1-status">execd.v1.Status</a></td>
<td><pre>
json_name: status
go_name: Status</pre></td>
</tr>
</table>



<a name="execd-v1-status"></a>
### execd.v1.Status

<table>
<tr><th>Value</th><th>Description</th></tr>
<tr>
<td>STATUS_UNSPECIFIED</td>
<td></td>
</tr><tr>
<td>STATUS_RUNNING</td>
<td></td>
</tr><tr>
<td>STATUS_EXITED</td>
<td></td>
</tr><tr>
<td>STATUS_SIGNALED</td>
<td></td>
</tr><tr>
<td>STATUS_LOST</td>
<td><pre>
STATUS_LOST is any process execd does not hold: forgotten, or spawned
before it restarted.
</pre></td>
</tr><tr>
<td>STATUS_FAULTED</td>
<td><pre>
STATUS_FAULTED is a process whose end or output execd could not observe:
the wait for its leader or the copy of its output failed. The fault is
execd's, not the process's: a process a signal ended is SIGNALED. execd
logs what failed.
</pre></td>
</tr>
</table>


<a name="google-protobuf"></a>
# google.protobuf

<a name="google-protobuf-messages"></a>
## Messages

<a name="google-protobuf-any"></a>
### google.protobuf.Any

<pre>
`Any` contains an arbitrary serialized protocol buffer message along with a
URL that describes the type of the serialized message.

In its binary encoding, an `Any` is an ordinary message; but in other wire
forms like JSON, it has a special encoding. The format of the type URL is
described on the `type_url` field.

Protobuf APIs provide utilities to interact with `Any` values:

- A 'pack' operation accepts a message and constructs a generic `Any` wrapper
  around it.
- An 'unpack' operation reads the content of an `Any` message, either into an
  existing message or a new one. Unpack operations must check the type of the
  value they unpack against the declared `type_url`.
- An 'is' operation decides whether an `Any` contains a message of the given
  type, i.e. whether it can 'unpack' that type.

The JSON format representation of an `Any` follows one of these cases:

- For types without special-cased JSON encodings, the JSON format
  representation of the `Any` is the same as that of the message, with an
  additional `@type` field which contains the type URL.
- For types with special-cased JSON encodings (typically called 'well-known'
  types, listed in https://protobuf.dev/programming-guides/json/#any), the
  JSON format representation has a key `@type` which contains the type URL
  and a key `value` which contains the JSON-serialized value.

The text format representation of an `Any` is like a message with one field
whose name is the type URL in brackets. For example, an `Any` containing a
`foo.Bar` message may be written `[type.googleapis.com/foo.Bar] { a: 2 }`.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>type_url</td>
<td>string</td>
<td><pre>
Identifies the type of the serialized Protobuf message with a URI reference
consisting of a prefix ending in a slash and the fully-qualified type name.

Example: type.googleapis.com/google.protobuf.StringValue

This string must contain at least one `/` character, and the content after
the last `/` must be the fully-qualified name of the type in canonical
form, without a leading dot. Do not write a scheme on these URI references
so that clients do not attempt to contact them.

The prefix is arbitrary and Protobuf implementations are expected to
simply strip off everything up to and including the last `/` to identify
the type. `type.googleapis.com/` is a common default prefix that some
legacy implementations require. This prefix does not indicate the origin of
the type, and URIs containing it are not expected to respond to any
requests.

All type URL strings must be legal URI references with the additional
restriction (for the text format) that the content of the reference
must consist only of alphanumeric characters, percent-encoded escapes, and
characters in the following set (not including the outer backticks):
`/-.~_!$&()*+,;=`. Despite our allowing percent encodings, implementations
should not unescape them to prevent confusion with existing parsers. For
example, `type.googleapis.com%2FFoo` should be rejected.

In the original design of `Any`, the possibility of launching a type
resolution service at these type URLs was considered but Protobuf never
implemented one and considers contacting these URLs to be problematic and
a potential security issue. Do not attempt to contact type URLs.<br>

json_name: typeUrl
go_name: TypeUrl</pre></td>
</tr><tr>
<td>value</td>
<td>bytes</td>
<td><pre>
Holds a Protobuf serialization of the type described by type_url.<br>

json_name: value
go_name: Value</pre></td>
</tr>
</table>



<a name="google-protobuf-duration"></a>
### google.protobuf.Duration

<pre>
A Duration represents a signed, fixed-length span of time represented
as a count of seconds and fractions of seconds at nanosecond
resolution. It is independent of any calendar and concepts like "day"
or "month". It is related to Timestamp in that the difference between
two Timestamp values is a Duration and it can be added or subtracted
from a Timestamp. Range is approximately +-10,000 years.

# Examples

Example 1: Compute Duration from two Timestamps in pseudo code.

    Timestamp start = ...;
    Timestamp end = ...;
    Duration duration = ...;

    duration.seconds = end.seconds - start.seconds;
    duration.nanos = end.nanos - start.nanos;

    if (duration.seconds < 0 && duration.nanos > 0) {
      duration.seconds += 1;
      duration.nanos -= 1000000000;
    } else if (duration.seconds > 0 && duration.nanos < 0) {
      duration.seconds -= 1;
      duration.nanos += 1000000000;
    }

Example 2: Compute Timestamp from Timestamp + Duration in pseudo code.

    Timestamp start = ...;
    Duration duration = ...;
    Timestamp end = ...;

    end.seconds = start.seconds + duration.seconds;
    end.nanos = start.nanos + duration.nanos;

    if (end.nanos < 0) {
      end.seconds -= 1;
      end.nanos += 1000000000;
    } else if (end.nanos >= 1000000000) {
      end.seconds += 1;
      end.nanos -= 1000000000;
    }

Example 3: Compute Duration from datetime.timedelta in Python.

    td = datetime.timedelta(days=3, minutes=10)
    duration = Duration()
    duration.FromTimedelta(td)

# JSON Mapping

In JSON format, the Duration type is encoded as a string rather than an
object, where the string ends in the suffix "s" (indicating seconds) and
is preceded by the number of seconds, with nanoseconds expressed as
fractional seconds. For example, 3 seconds with 0 nanoseconds should be
encoded in JSON format as "3s", while 3 seconds and 1 nanosecond should
be expressed in JSON format as "3.000000001s", and 3 seconds and 1
microsecond should be expressed in JSON format as "3.000001s".
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>nanos</td>
<td>int32</td>
<td><pre>
Signed fractions of a second at nanosecond resolution of the span
of time. Durations less than one second are represented with a 0
`seconds` field and a positive or negative `nanos` field. For durations
of one second or more, a non-zero value for the `nanos` field must be
of the same sign as the `seconds` field. Must be from -999,999,999
to +999,999,999 inclusive.<br>

json_name: nanos
go_name: Nanos</pre></td>
</tr><tr>
<td>seconds</td>
<td>int64</td>
<td><pre>
Signed seconds of the span of time. Must be from -315,576,000,000
to +315,576,000,000 inclusive. Note: these bounds are computed from:
60 sec/min * 60 min/hr * 24 hr/day * 365.25 days/year * 10000 years<br>

json_name: seconds
go_name: Seconds</pre></td>
</tr>
</table>



<a name="google-protobuf-timestamp"></a>
### google.protobuf.Timestamp

<pre>
A Timestamp represents a point in time independent of any time zone or local
calendar, encoded as a count of seconds and fractions of seconds at
nanosecond resolution. The count is relative to an epoch at UTC midnight on
January 1, 1970, in the proleptic Gregorian calendar which extends the
Gregorian calendar backwards to year one.

All minutes are 60 seconds long. Leap seconds are "smeared" so that no leap
second table is needed for interpretation, using a [24-hour linear
smear](https://developers.google.com/time/smear).

The range is from 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999999Z. By
restricting to that range, we ensure that we can convert to and from [RFC
3339](https://www.ietf.org/rfc/rfc3339.txt) date strings.

# Examples

Example 1: Compute Timestamp from POSIX `time()`.

    Timestamp timestamp;
    timestamp.set_seconds(time(NULL));
    timestamp.set_nanos(0);

Example 2: Compute Timestamp from POSIX `gettimeofday()`.

    struct timeval tv;
    gettimeofday(&tv, NULL);

    Timestamp timestamp;
    timestamp.set_seconds(tv.tv_sec);
    timestamp.set_nanos(tv.tv_usec * 1000);

Example 3: Compute Timestamp from Win32 `GetSystemTimeAsFileTime()`.

    FILETIME ft;
    GetSystemTimeAsFileTime(&ft);
    UINT64 ticks = (((UINT64)ft.dwHighDateTime) << 32) | ft.dwLowDateTime;

    // A Windows tick is 100 nanoseconds. Windows epoch 1601-01-01T00:00:00Z
    // is 11644473600 seconds before Unix epoch 1970-01-01T00:00:00Z.
    Timestamp timestamp;
    timestamp.set_seconds((INT64) ((ticks / 10000000) - 11644473600LL));
    timestamp.set_nanos((INT32) ((ticks % 10000000) * 100));

Example 4: Compute Timestamp from Java `System.currentTimeMillis()`.

    long millis = System.currentTimeMillis();

    Timestamp timestamp = Timestamp.newBuilder().setSeconds(millis / 1000)
        .setNanos((int) ((millis % 1000) * 1000000)).build();

Example 5: Compute Timestamp from Java `Instant.now()`.

    Instant now = Instant.now();

    Timestamp timestamp =
        Timestamp.newBuilder().setSeconds(now.getEpochSecond())
            .setNanos(now.getNano()).build();

Example 6: Compute Timestamp from current time in Python.

    timestamp = Timestamp()
    timestamp.GetCurrentTime()

# JSON Mapping

In JSON format, the Timestamp type is encoded as a string in the
[RFC 3339](https://www.ietf.org/rfc/rfc3339.txt) format. That is, the
format is "{year}-{month}-{day}T{hour}:{min}:{sec}[.{frac_sec}]Z"
where {year} is always expressed using four digits while {month}, {day},
{hour}, {min}, and {sec} are zero-padded to two digits each. The fractional
seconds, which can go up to 9 digits (i.e. up to 1 nanosecond resolution),
are optional. The "Z" suffix indicates the timezone ("UTC"); the timezone
is required. A ProtoJSON serializer should always use UTC (as indicated by
"Z") when printing the Timestamp type and a ProtoJSON parser should be
able to accept both UTC and other timezones (as indicated by an offset).

For example, "2017-01-15T01:30:15.01Z" encodes 15.01 seconds past
01:30 UTC on January 15, 2017.

In JavaScript, one can convert a Date object to this format using the
standard
[toISOString()](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Date/toISOString)
method. In Python, a standard `datetime.datetime` object can be converted
to this format using
[`strftime`](https://docs.python.org/2/library/time.html#time.strftime) with
the time format spec '%Y-%m-%dT%H:%M:%S.%fZ'. Likewise, in Java, one can use
the Joda Time's [`ISODateTimeFormat.dateTime()`](
http://joda-time.sourceforge.net/apidocs/org/joda/time/format/ISODateTimeFormat.html#dateTime()
) to obtain a formatter capable of generating timestamps in this format.
</pre>

<table>
<tr>
<th>Attribute</th>
<th>Type</th>
<th>Description</th>
</tr>
<tr>
<td>nanos</td>
<td>int32</td>
<td><pre>
Non-negative fractions of a second at nanosecond resolution. This field is
the nanosecond portion of the duration, not an alternative to seconds.
Negative second values with fractions must still have non-negative nanos
values that count forward in time. Must be between 0 and 999,999,999
inclusive.<br>

json_name: nanos
go_name: Nanos</pre></td>
</tr><tr>
<td>seconds</td>
<td>int64</td>
<td><pre>
Represents seconds of UTC time since Unix epoch 1970-01-01T00:00:00Z. Must
be between -62135596800 and 253402300799 inclusive (which corresponds to
0001-01-01T00:00:00Z to 9999-12-31T23:59:59Z).<br>

json_name: seconds
go_name: Seconds</pre></td>
</tr>
</table>

