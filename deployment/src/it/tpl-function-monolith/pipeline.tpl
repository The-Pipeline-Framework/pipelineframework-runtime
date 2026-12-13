module org.pipelineframework.it.function
app "Typed Function" via rest on function

java org.pipelineframework.it.function.domain
  record PartnerRequest
    attributes: map<string, string>
    note?: string
  record AppConfigRequest
    attributes: map<string, string>
    section: string
  union BrokerRequest
    partnerRequest: PartnerRequest
    app_config: AppConfigRequest
  record ByodS3Invocation
    attributes: map<string, string>
    summary: string
  record ParsedRequest
    attributes: map<string, string>
    summary: string
  record PreparedReceipt
    attributes: map<string, string>
    summary: string
  record BrokerReceipt
    attributes: map<string, string>
    summary: string
    note?: string
  record EmptyRequest
    attributes: map<string, string>
    summary: string
  union BrokerResult
    accepted: BrokerReceipt
    empty_request: EmptyRequest

pipeline of BrokerResult: main
  unpack BrokerRequest
  parse ByodS3Invocation
  guard ParsedRequest (when = !isEmpty(input.summary), code = "EMPTY", reason = "Empty summary")
  project ParsedRequest: PreparedReceipt (attributes = input.attributes, summary = upper(input.summary))
  route PreparedReceipt to BrokerResult
    when input.summary == "OMITTED": empty_request (attributes = input.attributes, summary = input.summary)
    otherwise: accepted (attributes = input.attributes, summary = input.summary)
