//go:build !docker

package dynamodbstore_test

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

const (
	validation = "ValidationException"
	denied     = "AccessDeniedException"
	condFailed = "ConditionalCheckFailed"

	// the operations and the answers that the tests name more than twice.
	opUpdate       = "UpdateItem"
	opTransact     = "TransactWriteItems"
	codeThrottling = "ThrottlingException"
	modeSnapshot   = "snapshot"
	pendingSecond  = "second"

	writeLimit = 25
	triple     = 3
	pair       = 2
	quad       = 4
)

const (
	itemLimit    = 400 * 1024 // the service: an item is at most 400 KB
	sortKeyLimit = 1024       // the service: the sort key of an index is at most 1024 bytes
)

var sectionWord = regexp.MustCompile(`\b(SET|ADD|DELETE|REMOVE)\b`)

type attrs = map[string]types.AttributeValue

// fakeDynamo is a deterministic in-memory DynamoDB for the narrow port of the adapter. It reads the condition and
// update expressions that the adapter writes (attribute_not_exists, =, <, <=, >, >=, AND, OR; SET, ADD, DELETE,
// REMOVE), keeps a log of the operations, refuses every operation whose IAM action is not allowed, and has the seams
// that a test needs: an error before an operation, unprocessed items, a page size.
type fakeDynamo struct {
	allowed map[string]bool
	items   map[string]attrs
	// before runs ahead of every operation (name, how many of that name came before); an error is the answer.
	before func(op string, nth int) error
	counts map[string]int
	calls  []string
	// leaveWrites and leaveGets: the next calls of BatchWriteItem and BatchGetItem leave everything unprocessed.
	leaveWrites int
	leaveGets   int
	pageSize    int
	mu          sync.Mutex
}

func newFake(allowed []string) *fakeDynamo {
	fake := &fakeDynamo{items: map[string]attrs{}, counts: map[string]int{}, pageSize: 1000}

	if allowed != nil {
		fake.allowed = map[string]bool{}

		for _, action := range allowed {
			fake.allowed[action] = true
		}
	}

	return fake
}

func keyText(key attrs) string {
	return text(key[dynamoproto.AttrPK]) + "\x00" + text(key[dynamoproto.AttrSK])
}

// nameOf resolves a placeholder; a name without one is itself.
func nameOf(names map[string]string, token string) string {
	if resolved, found := names[token]; found {
		return resolved
	}

	return token
}

// wrapErr names the call that failed; a call that did not fail stays nil.
func wrapErr(call string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%s: %w", call, err)
}

func apiErr(code, message string) error { return &smithy.GenericAPIError{Code: code, Message: message} }

func (f *fakeDynamo) GetItem(
	ctx context.Context, input *dynamodb.GetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.GetItemOutput, error) {
	err := f.enter(ctx, "GetItem", "GetItem")
	if err != nil {
		return nil, err
	}

	if !aws.ToBool(input.ConsistentRead) {
		return nil, apiErr(validation, "the adapter must read consistently")
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	return &dynamodb.GetItemOutput{Item: maps.Clone(f.items[keyText(input.Key)])}, nil
}

func (f *fakeDynamo) BatchGetItem(
	ctx context.Context, input *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	err := f.enter(ctx, "BatchGetItem", "BatchGetItem")
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]attrs{}}

	for table, request := range input.RequestItems {
		if !aws.ToBool(request.ConsistentRead) {
			return nil, apiErr(validation, "the adapter must read consistently")
		}

		if len(request.Keys) > dynamoproto.MaxBatchKeys {
			return nil, apiErr(validation, "too many keys in one request")
		}

		if f.leaveGets > 0 {
			f.leaveGets--
			out.UnprocessedKeys = map[string]types.KeysAndAttributes{table: request}

			continue
		}

		for _, key := range request.Keys {
			if item, found := f.items[keyText(key)]; found {
				out.Responses[table] = append(out.Responses[table], attrs{dynamoproto.AttrPK: item[dynamoproto.AttrPK]})
			}
		}
	}

	return out, nil
}

func (f *fakeDynamo) Query(
	ctx context.Context, input *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	err := f.enter(ctx, "Query", "Query")
	if err != nil {
		return nil, err
	}

	if aws.ToString(input.IndexName) != dynamoproto.IndexMembers {
		return nil, apiErr(validation, "only the index of the members is queried")
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	segment := text(input.ExpressionAttributeValues[":seg"])
	rows := make([]attrs, 0)

	for _, item := range f.items {
		if text(item[dynamoproto.AttrSeg]) == segment {
			rows = append(rows, item)
		}
	}

	slices.SortFunc(rows, func(a, b attrs) int {
		return strings.Compare(text(a[dynamoproto.AttrPK]), text(b[dynamoproto.AttrPK]))
	})

	if start := text(input.ExclusiveStartKey[dynamoproto.AttrPK]); start != "" {
		rows = slices.DeleteFunc(rows, func(row attrs) bool { return text(row[dynamoproto.AttrPK]) <= start })
	}

	out := &dynamodb.QueryOutput{}

	if len(rows) > f.pageSize {
		rows = rows[:f.pageSize]
		last := rows[len(rows)-1]
		out.LastEvaluatedKey = attrs{
			dynamoproto.AttrPK: last[dynamoproto.AttrPK],
			dynamoproto.AttrSK: last[dynamoproto.AttrSK],
		}
	}

	out.Count = int32(len(rows))

	if input.Select != types.SelectCount {
		for _, row := range rows {
			out.Items = append(out.Items, maps.Clone(row))
		}
	}

	return out, nil
}

func (f *fakeDynamo) UpdateItem(
	ctx context.Context, input *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	err := f.enter(ctx, opUpdate, opUpdate)
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	item := maps.Clone(f.items[keyText(input.Key)])
	if item == nil {
		item = maps.Clone(input.Key)
	}

	ok, err := holds(
		aws.ToString(input.ConditionExpression),
		input.ExpressionAttributeNames,
		input.ExpressionAttributeValues,
		item,
	)
	if err != nil {
		return nil, err
	}

	if !ok {
		return nil, &types.ConditionalCheckFailedException{Message: aws.String("The conditional request failed")}
	}

	before := maps.Clone(item)

	touched, err := update(
		aws.ToString(input.UpdateExpression),
		input.ExpressionAttributeNames,
		input.ExpressionAttributeValues,
		item,
	)
	if err != nil {
		return nil, err
	}

	if itemBytes(item) > itemLimit {
		return nil, apiErr(validation, "Item size to update has exceeded the maximum allowed size")
	}

	f.items[keyText(input.Key)] = item
	out := &dynamodb.UpdateItemOutput{}

	switch input.ReturnValues {
	case types.ReturnValueUpdatedNew:
		out.Attributes = pick(item, touched)
	case types.ReturnValueUpdatedOld:
		out.Attributes = pick(before, touched)
	case types.ReturnValueAllNew:
		out.Attributes = maps.Clone(item)
	case types.ReturnValueNone, types.ReturnValueAllOld:
	}

	return out, nil
}

func (f *fakeDynamo) DeleteItem(
	ctx context.Context, input *dynamodb.DeleteItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.DeleteItemOutput, error) {
	err := f.enter(ctx, "DeleteItem", "DeleteItem")
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	item := f.items[keyText(input.Key)]

	ok, err := holds(
		aws.ToString(input.ConditionExpression),
		input.ExpressionAttributeNames,
		input.ExpressionAttributeValues,
		item,
	)
	if err != nil {
		return nil, err
	}

	if !ok {
		return nil, &types.ConditionalCheckFailedException{Message: aws.String("The conditional request failed")}
	}

	delete(f.items, keyText(input.Key))

	return &dynamodb.DeleteItemOutput{}, nil
}

func pick(item attrs, names []string) attrs {
	out := attrs{}

	for _, name := range names {
		if value, found := item[name]; found {
			out[name] = value
		}
	}

	return out
}

func (f *fakeDynamo) BatchWriteItem(
	ctx context.Context, input *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	err := f.enter(ctx, "BatchWriteItem", batchActions(input)...)
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	out := &dynamodb.BatchWriteItemOutput{}

	for table, requests := range input.RequestItems {
		if len(requests) > writeLimit {
			return nil, apiErr(validation, "too many items in one request")
		}

		if f.leaveWrites > 0 {
			f.leaveWrites--
			out.UnprocessedItems = map[string][]types.WriteRequest{table: requests}

			continue
		}

		err = f.writeRequests(requests)
		if err != nil {
			return nil, err
		}
	}

	return out, nil
}

// batchActions are the IAM actions that a batch write needs: its own, and one for each request.
func batchActions(input *dynamodb.BatchWriteItemInput) []string {
	actions := []string{"BatchWriteItem"}

	for _, requests := range input.RequestItems {
		for _, request := range requests {
			if request.PutRequest != nil {
				actions = append(actions, "PutItem")
			} else {
				actions = append(actions, "DeleteItem")
			}
		}
	}

	return actions
}

func (f *fakeDynamo) TransactWriteItems(
	ctx context.Context, input *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options),
) (*dynamodb.TransactWriteItemsOutput, error) {
	err := f.enter(ctx, opTransact, transactActions(input)...)
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	err = f.checkTransaction(input.TransactItems)
	if err != nil {
		return nil, err
	}

	for _, one := range input.TransactItems {
		if one.Put != nil {
			putErr := checkPut(one.Put.Item)
			if putErr != nil {
				return nil, putErr
			}
		}
	}

	// stage every change first: a transaction is all or nothing, and an item over its size cancels it
	staged := maps.Clone(f.items)

	for i, one := range input.TransactItems {
		switch {
		case one.Put != nil:
			staged[keyText(one.Put.Item)] = maps.Clone(one.Put.Item)
		case one.Delete != nil:
			delete(staged, keyText(one.Delete.Key))
		case one.Update != nil:
			stageErr := stageUpdate(staged, input.TransactItems, i)
			if stageErr != nil {
				return nil, stageErr
			}
		}
	}

	f.items = staged

	return &dynamodb.TransactWriteItemsOutput{}, nil
}

// enter logs the operation, checks the context, the allow-list and the before hook.
func (f *fakeDynamo) enter(ctx context.Context, operation string, actions ...string) error {
	f.mu.Lock()
	f.calls = append(f.calls, operation)
	nth := f.counts[operation]
	f.counts[operation]++
	hook := f.before
	f.mu.Unlock()

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}

	for _, action := range actions {
		if f.allowed != nil && !f.allowed["dynamodb:"+action] {
			return apiErr(denied, "not authorized to perform dynamodb:"+action)
		}
	}

	if hook != nil {
		return hook(operation, nth)
	}

	return nil
}

// put stores a copy of an item (a test seam for the state that a hand edit leaves).
func (f *fakeDynamo) put(item attrs) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.items[keyText(item)] = maps.Clone(item)
}

// get returns a copy of an item, nil for none.
func (f *fakeDynamo) get(partition, sortKey string) attrs {
	f.mu.Lock()
	defer f.mu.Unlock()

	return maps.Clone(f.items[partition+"\x00"+sortKey])
}

// count returns how many items the table holds whose partition key starts with the prefix.
func (f *fakeDynamo) count(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	total := 0

	for _, item := range f.items {
		if strings.HasPrefix(text(item[dynamoproto.AttrPK]), prefix) {
			total++
		}
	}

	return total
}

// operations returns the log of the operations.
func (f *fakeDynamo) operations() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.calls)
}

// writeRequests checks every put of one table's batch, then applies the whole batch.
func (f *fakeDynamo) writeRequests(requests []types.WriteRequest) error {
	for _, request := range requests {
		if request.PutRequest != nil {
			err := checkPut(request.PutRequest.Item)
			if err != nil {
				return err
			}
		}
	}

	for _, request := range requests {
		if request.PutRequest != nil {
			f.items[keyText(request.PutRequest.Item)] = maps.Clone(request.PutRequest.Item)
		} else {
			delete(f.items, keyText(request.DeleteRequest.Key))
		}
	}

	return nil
}

// transactActions are the IAM actions that a transaction needs: its own, and one for each item.
func transactActions(input *dynamodb.TransactWriteItemsInput) []string {
	actions := []string{opTransact}

	for _, one := range input.TransactItems {
		switch {
		case one.Put != nil:
			actions = append(actions, "PutItem")
		case one.Update != nil:
			actions = append(actions, opUpdate)
		case one.Delete != nil:
			actions = append(actions, "DeleteItem")
		}
	}

	return actions
}

// stageUpdate applies the update of item i to the staged table: an item over its size cancels the transaction.
func stageUpdate(staged map[string]attrs, items []types.TransactWriteItem, i int) error {
	one := items[i]

	item := maps.Clone(staged[keyText(one.Update.Key)])
	if item == nil {
		item = maps.Clone(one.Update.Key)
	}

	_, err := update(aws.ToString(one.Update.UpdateExpression), one.Update.ExpressionAttributeNames,
		one.Update.ExpressionAttributeValues, item)
	if err != nil {
		return err
	}

	if itemBytes(item) > itemLimit {
		reasons := make([]types.CancellationReason, len(items))
		for j := range reasons {
			reasons[j] = types.CancellationReason{Code: aws.String("None")}
		}

		reasons[i] = types.CancellationReason{
			Code:    aws.String("ValidationError"),
			Message: aws.String("Item size to update has exceeded the maximum allowed size"),
		}

		return &types.TransactionCanceledException{CancellationReasons: reasons}
	}

	staged[keyText(one.Update.Key)] = item

	return nil
}

// holds evaluates a condition (empty is true) against an item, supporting parentheses, AND, and OR.
func holds(expr string, names map[string]string, values, item attrs) (bool, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return true, nil
	}

	if orParts := splitTopLevel(expr, " OR "); len(orParts) > 1 {
		return evalParts(orParts, true, names, values, item)
	}

	if andParts := splitTopLevel(expr, " AND "); len(andParts) > 1 {
		return evalParts(andParts, false, names, values, item)
	}

	if wrappedInParens(expr) {
		return holds(expr[1:len(expr)-1], names, values, item)
	}

	return atomHolds(expr, names, values, item)
}

func evalParts(parts []string, anyMatch bool, names map[string]string, values, item attrs) (bool, error) {
	for _, part := range parts {
		ok, err := holds(part, names, values, item)
		if err != nil {
			return false, err
		}

		if ok == anyMatch {
			return anyMatch, nil
		}
	}

	return !anyMatch, nil
}

func splitTopLevel(expr, sep string) []string {
	var parts []string

	depth := 0
	start := 0

	for i := 0; i < len(expr); i++ {
		switch expr[i] {
		case '(':
			depth++
		case ')':
			depth--
		default:
			if depth == 0 && strings.HasPrefix(expr[i:], sep) {
				parts = append(parts, strings.TrimSpace(expr[start:i]))
				start = i + len(sep)
				i += len(sep) - 1
			}
		}
	}

	parts = append(parts, strings.TrimSpace(expr[start:]))

	return parts
}

func wrappedInParens(expr string) bool {
	if len(expr) < 2 || expr[0] != '(' || expr[len(expr)-1] != ')' {
		return false
	}

	depth := 0

	for i := range len(expr) - 1 {
		switch expr[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return false
			}
		}
	}

	return depth == 1
}

func sameAttrValue(a, b types.AttributeValue) bool {
	switch left := a.(type) {
	case *types.AttributeValueMemberS:
		right, ok := b.(*types.AttributeValueMemberS)

		return ok && left.Value == right.Value
	case *types.AttributeValueMemberN:
		right, ok := b.(*types.AttributeValueMemberN)

		return ok && left.Value == right.Value
	case *types.AttributeValueMemberBOOL:
		right, ok := b.(*types.AttributeValueMemberBOOL)

		return ok && left.Value == right.Value
	default:
		return false
	}
}

func atomHolds(atom string, names map[string]string, values, item attrs) (bool, error) {
	if inner, ok := strings.CutPrefix(atom, "attribute_not_exists("); ok {
		_, found := item[nameOf(names, strings.TrimSuffix(inner, ")"))]

		return !found, nil
	}

	parts := strings.Fields(atom)
	if len(parts) != triple {
		return false, apiErr(validation, "the fake cannot read the condition "+atom)
	}

	have, found := item[nameOf(names, parts[0])]
	want := values[parts[2]]

	if !found {
		return false, nil
	}

	if parts[1] == "=" {
		return sameAttrValue(have, want), nil
	}

	left, err := strconv.ParseInt(text(have), 10, 64)
	if err != nil {
		return false, apiErr(validation, "not a number: "+text(have))
	}

	right, err := strconv.ParseInt(text(want), 10, 64)
	if err != nil {
		return false, apiErr(validation, "not a number: "+text(want))
	}

	switch parts[1] {
	case "<":
		return left < right, nil
	case ">":
		return left > right, nil
	case ">=":
		return left >= right, nil
	case "<=":
		return left <= right, nil
	}

	return false, apiErr(validation, "the fake cannot read the operator "+parts[1])
}

// update applies an update expression to the item and returns the names of the attributes it touched.
func update(expr string, names map[string]string, values, item attrs) ([]string, error) {
	var touched []string

	spots := sectionWord.FindAllStringIndex(expr, -1)

	for i, spot := range spots {
		end := len(expr)
		if i+1 < len(spots) {
			end = spots[i+1][0]
		}

		word, body := expr[spot[0]:spot[1]], strings.TrimSpace(expr[spot[1]:end])

		for _, clause := range topLevel(body) {
			name, err := clauseApply(word, strings.Fields(clause), names, values, item)
			if err != nil {
				return nil, err
			}

			touched = append(touched, name)
		}
	}

	return touched, nil
}

func clauseApply(word string, parts []string, names map[string]string, values, item attrs) (string, error) {
	switch {
	case word == "REMOVE" && len(parts) == 1:
		name := nameOf(names, parts[0])
		delete(item, name)

		return name, nil
	case word == "SET" && len(parts) == triple && parts[1] == "=":
		name := nameOf(names, parts[0])
		item[name] = values[parts[2]]

		return name, nil
	case word == "SET" && len(parts) == quad && parts[1] == "=": // name = if_not_exists(name, :v)
		return setIfNotExists(parts, names, values, item)
	case (word == "ADD" || word == "DELETE") && len(parts) == pair:
		name := nameOf(names, parts[0])

		return name, change(word, item, name, values[parts[1]])
	}

	return "", apiErr(validation, "the fake cannot read the update "+word+" "+strings.Join(parts, " "))
}

// setIfNotExists is the clause name = if_not_exists(name, :v) of SET, split at its spaces.
func setIfNotExists(parts []string, names map[string]string, values, item attrs) (string, error) {
	name := nameOf(names, parts[0])
	inner := strings.TrimSuffix(strings.TrimPrefix(parts[2]+parts[3], "if_not_exists("), ")")
	args := strings.Split(inner, ",")

	if !strings.HasPrefix(parts[2], "if_not_exists(") || len(args) != pair || nameOf(names, args[0]) != name {
		return "", apiErr(validation, "the fake cannot read the update SET "+strings.Join(parts, " "))
	}

	if _, has := item[name]; !has {
		item[name] = values[args[1]]
	}

	return name, nil
}

// topLevel splits an update body at the commas that are not inside parentheses.
func topLevel(body string) []string {
	var (
		out   []string
		depth int
		from  int
	)

	for i, char := range body {
		switch char {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, body[from:i])
				from = i + 1
			}
		}
	}

	return append(out, body[from:])
}

// change is ADD (a number, or the union of a set) or DELETE (out of a set).
func change(word string, item attrs, name string, value types.AttributeValue) error {
	wrong := apiErr(validation, "An operand in the update expression has an incorrect data type")
	have, found := item[name]

	switch typed := value.(type) {
	case *types.AttributeValueMemberN:
		if found {
			if _, isNum := have.(*types.AttributeValueMemberN); !isNum {
				return wrong
			}
		}

		//nolint:errcheck // test fake parses controlled numeric fixture
		sum, _ := strconv.ParseInt(typed.Value, 10, 64)
		if found {
			//nolint:errcheck // test fake parses controlled numeric fixture
			old, _ := strconv.ParseInt(text(have), 10, 64)
			sum += old
		}

		item[name] = &types.AttributeValueMemberN{Value: strconv.FormatInt(sum, 10)}

		return nil
	case *types.AttributeValueMemberSS:
		var current []string

		if found {
			set, isSet := have.(*types.AttributeValueMemberSS)
			if !isSet {
				return wrong
			}

			current = set.Value
		}

		if word == "ADD" {
			current = append(slices.Clone(current), typed.Value...)
			slices.Sort(current)
			current = slices.Compact(current)
		} else {
			current = slices.DeleteFunc(
				slices.Clone(current),
				func(id string) bool { return slices.Contains(typed.Value, id) },
			)
		}

		if len(current) == 0 {
			delete(item, name)

			return nil
		}

		item[name] = &types.AttributeValueMemberSS{Value: current}

		return nil
	}

	return wrong
}

func str(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

func numberOf(n int64) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
}

// metaItem builds an item with the sort key of the metadata, and string attributes: the partition, then name and
// value pairs.
func metaItem(partition string, pairs ...string) attrs {
	item := attrs{dynamoproto.AttrPK: str(partition), dynamoproto.AttrSK: str(dynamoproto.SKMeta)}

	for i := 0; i+1 < len(pairs); i += 2 {
		item[pairs[i]] = str(pairs[i+1])
	}

	return item
}

// checkTransaction evaluates the conditions of a transaction: one failed condition cancels the whole.
func (f *fakeDynamo) checkTransaction(items []types.TransactWriteItem) error {
	reasons := make([]types.CancellationReason, len(items))
	failed := false

	for i, one := range items {
		reasons[i] = types.CancellationReason{Code: aws.String("None")}

		if one.Update == nil {
			continue
		}

		ok, err := holds(aws.ToString(one.Update.ConditionExpression), one.Update.ExpressionAttributeNames,
			one.Update.ExpressionAttributeValues, f.items[keyText(one.Update.Key)])
		if err != nil {
			return err
		}

		if !ok {
			reasons[i].Code, failed = aws.String(condFailed), true
		}
	}

	if failed {
		f.reportSizes(items, reasons) // the service reports every item that fails, not only the first

		return &types.TransactionCanceledException{CancellationReasons: reasons}
	}

	return nil
}

// reportSizes marks, among the items whose condition did not fail, the updates that would leave an item over its size.
func (f *fakeDynamo) reportSizes(items []types.TransactWriteItem, reasons []types.CancellationReason) {
	for i, one := range items {
		if one.Update == nil || aws.ToString(reasons[i].Code) != "None" {
			continue
		}

		item := maps.Clone(f.items[keyText(one.Update.Key)])
		if item == nil {
			item = maps.Clone(one.Update.Key)
		}

		_, err := update(aws.ToString(one.Update.UpdateExpression), one.Update.ExpressionAttributeNames,
			one.Update.ExpressionAttributeValues, item)
		if err == nil && itemBytes(item) > itemLimit {
			reasons[i] = types.CancellationReason{
				Code:    aws.String("ValidationError"),
				Message: aws.String("Item size to update has exceeded the maximum allowed size"),
			}
		}
	}
}

// itemBytes is the size rule of the service, written from its documentation and independent of the estimate of the
// adapter (it never calls dynamoproto.SetItemBytes): an item is the sum of the UTF-8 byte lengths of its attribute
// names and of its values. A string counts its bytes; a number counts about one byte for each two significant digits,
// plus one; a string set counts the bytes of each element and nothing more for the set or the element.
func itemBytes(item attrs) int {
	total := 0

	for name, value := range item {
		total += len(name)

		switch typed := value.(type) {
		case *types.AttributeValueMemberS:
			total += len(typed.Value)
		case *types.AttributeValueMemberN:
			total += numberBytes(typed.Value)
		case *types.AttributeValueMemberSS:
			for _, element := range typed.Value {
				total += len(element)
			}
		}
	}

	return total
}

// numberBytes is the documented size of a number: (significant digits / 2) + 1, rounded up for an odd count.
func numberBytes(number string) int {
	digits := strings.Trim(strings.NewReplacer("-", "", "+", "", ".", "").Replace(number), "0")

	return (len(digits)+1)/2 + 1
}

// checkPut refuses a whole item that is over the limit, or whose index sort key is too long, as a put does.
func checkPut(item attrs) error {
	if itemBytes(item) > itemLimit {
		return apiErr(validation, "Item size has exceeded the maximum allowed size")
	}

	if mid, ok := item[dynamoproto.AttrMID].(*types.AttributeValueMemberS); ok && len(mid.Value) > sortKeyLimit {
		return apiErr(validation, "One or more parameter values were invalid: Size of table index key attribute "+
			"is greater than the maximum allowed")
	}

	return nil
}
