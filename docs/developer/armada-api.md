# Armada API
<!-- TOC -->
- [Armada API](#armada-api)
  - [gRPC methods](#grpc-methods)
    - [`api.Submit`](#apisubmit)
    - [`api.QueueService`](#apiqueueservice)
    - [`api.Event`](#apievent)
    - [Internal-only methods](#internal-only-methods)
  - [REST API](#rest-api)
  - [Finding the Submit API implementation](#finding-the-submit-api-implementation)
  - [Authentication](#authentication)
    - [No authentication](#no-authentication)
    - [OpenID Authentication](#openid-authentication)
    - [Basic Authentication](#basic-authentication)
    - [Kerberos authentication](#kerberos-authentication)
  - [Permissions](#permissions)
    - [Global permissions](#global-permissions)
    - [Queue-specific permissions](#queue-specific-permissions)
    - [User permissions](#user-permissions)

Armada exposes an API via [Google Remote Procedure Call(gRPC)](https://en.wikipedia.org/wiki/GRPC) or REST.

The Armada API enables remote clients (any system that has network connectivity to the Armada cluster) to run the usual Armada workflows. For example, creating or querying queues, submitting new Armada jobs, querying job status and cancelling jobs.

The two most used clients are:

* the Lookout web UI for Armada (for monitoring job progress and results)
* the armadactl ("armada control") command-line tool for creating queues, job submission, prioritisation, watching, cancellation and so on

## gRPC methods

The Armada API is defined in the `/pkg/api` folder, with `*.proto` files as the source for all generated code. 

The `/pkg/api` folder also contains generated clients, and together with helper methods from `/pkg/client`, enables you to call the Armada API from go code. For examples, [see the armadactl code](https://github.com/armadaproject/armada/blob/master/cmd/armadactl/cmd/submit.go).

The following API subset defined in `/pkg/api` is intended for public use. The `.proto` files linked below are the source of truth for the full list of methods and their request and response types.

### `api.Submit`

Job operations: submitting, cancelling (individual jobs or a whole job set), reprioritising and preempting jobs.

`api.Submit` also still exposes queue methods (`CreateQueue`, `GetQueue` and so on). These are deprecated and only forward to `api.QueueService`, so new clients should use `api.QueueService` instead.

[Read the `api.Submit` definition](https://github.com/armadaproject/armada/blob/master/pkg/api/submit.proto).

### `api.QueueService`

Queue operations: creating, updating, deleting, getting and listing queues, plus cordoning and uncordoning a queue and preempting or cancelling jobs on a queue.

[Read the `api.QueueService` definition](https://github.com/armadaproject/armada/blob/master/pkg/api/submit.proto) (defined in the same file as `api.Submit`).

### `api.Event`

* `/api.Event/GetJobSetEvents` - read events of jobs running under a particular `JobSet`

[Read the `api.Event` definition](https://github.com/armadaproject/armada/blob/master/pkg/api/event.proto).

### Internal-only methods

There are additional API methods defined in `proto` specifications, which are used by Armada executor and not intended to be used by external users. This API can change in any version.

* [`executorapi.proto`](https://github.com/armadaproject/armada/blob/master/pkg/executorapi/executorapi.proto) - job leasing and event reporting by the executor

## REST API

The REST API only exposes the public part of the gRPC API and it is implemented using [`grpc-gateway`](https://github.com/grpc-ecosystem/grpc-gateway).

[Swagger JSON specification](https://github.com/armadaproject/armada/blob/master/pkg/api/api.swagger.json) is also served by Armada under `my.armada.deployment/api/swagger.json`.

## Finding the Submit API implementation

For contributors investigating behaviour behind the `api.Submit` contract:

* [`internal/server/server.go`](https://github.com/armadaproject/armada/blob/master/internal/server/server.go) wires the services together. It builds the queue server with `queue.NewServer` and passes it into `submit.NewServer`. It then registers the submit server with `api.RegisterSubmitServer` and the same queue server, separately, with `api.RegisterQueueServiceServer`.
* [`internal/server/submit/submit.go`](https://github.com/armadaproject/armada/blob/master/internal/server/submit/submit.go) implements the job RPCs (`SubmitJobs`, `CancelJobs`, `CancelJobSet`, `ReprioritizeJobs`, `PreemptJobs`). Authorization (`authorize`) and job ID checks (`validateJobIds`) are written directly in this file. [Handler tests](https://github.com/armadaproject/armada/blob/master/internal/server/submit/submit_test.go) live alongside it.
* [`internal/server/submit/validation/`](https://github.com/armadaproject/armada/tree/master/internal/server/submit/validation) holds the shared request validators. `ValidateSubmitRequest` checks job submissions, and `ValidateQueueAndJobSet` checks the queue and job set on every cancel, preempt and reprioritize request. `ValidateReason` checks the reason on `CancelJobs`, `CancelJobSet` and `PreemptJobs`, and `ValidateJobSetFilter` checks the filter on `CancelJobSet`. Unit tests live alongside it.
* [`internal/server/queue/queue_service.go`](https://github.com/armadaproject/armada/blob/master/internal/server/queue/queue_service.go) implements `api.QueueService`. The deprecated queue methods on `api.Submit` only forward to it, so change queue behaviour here. Its tests are in [`queue_service_test.go`](https://github.com/armadaproject/armada/blob/master/internal/server/queue/queue_service_test.go).

## Authentication

Both gRPC and REST API support the same set of authentication methods. In the case of gRPC, all authentication methods use an `authorization` key in gRPC metadata. The REST API uses a standard HTTP authorisation header (which is translated by `grpc-gateway` to `authorization` metadata).

To set up different server authentication schemes, [see the Helm chart documentation](https://armadaproject.io/armada_helm_charts#Authentication).

### No authentication

For testing, Armada can be configured to accept no authentication. In this case, all operations use an `anonymous` user.

### OpenID Authentication

When the server is configured with OpenID, the Armada API accepts the authorisation header or metadata in the form `Bearer {oauth_token}`.

### Basic Authentication

For basic authentication, the Armada API accepts the standard authorisation header or metadata in the form `basic {base64(user:password)}`.

### Kerberos authentication

For Kerberos authentication, the Armada API accepts the same authorisation metadata for gRPC as standard Kerberos HTTP [SPNEGO](https://en.wikipedia.org/wiki/SPNEGO) authorisation headers. The API responds with a `WWW-Authenticate` header or metadata.

## Permissions

Armada will determine which actions you are able to perform, based on your user's permissions.
These are defined as global or on a per-queue basis.

### Global permissions

* `submit_any_jobs`
* `create_queue`
* `delete_queue`
* `cancel_any_jobs`
* `reprioritize_any_jobs`
* `watch_all_events`

[Learn more about global Armada permissions](https://github.com/armadaproject/armada/blob/master/internal/server/permissions/permissions.go).

### Queue-specific permissions

The following queue-specific permission verbs control what actions can be taken per individual queues:

* `submit`
* `cancel`
* `reprioritize`
* `watch`

[Learn more about permission verbs](https://github.com/armadaproject/armada/blob/master/pkg/client/queue/permission_verb.go).

### User permissions

The following table shows which permissions are required for a user to access each API endpoint (either directly or via a group).
Note that queue-specific permission require a user to be bound to a global permission as well (shown as tuples in the table).

| Endpoint           | Global Permissions      | Queue Permissions |
|--------------------|-------------------------|-------------------|
| `SubmitJobs`       | `submit_any_jobs`       | `submit`          |
| `CancelJobs`       | `cancel_any_jobs`       | `cancel`          |
| `ReprioritizeJobs` | `reprioritize_any_jobs` | `reprioritize`    |
| `CreateQueue`      | `create_queue`          |                   |
| `UpdateQueue`      | `create_queue`          |                   |
| `DeleteQueue`      | `delete_queue`          |                   |
| `GetQueue`         |                         |                   |
| `GetJobSetEvents`  | `watch_all_events`      | `watch`           |
