#include "server/request_handler.hpp"

namespace kv {
namespace server {

Response RequestHandler::execute(const Command& command) {
    switch (command.type) {
        case CommandType::Set:
            engine_.set(command.key, command.value);
            return Response{ResponseStatus::Ok, {}};

        case CommandType::Get: {
            auto value = engine_.get(command.key);
            if (!value) {
                return Response{ResponseStatus::NotFound, {}};
            }
            return Response{ResponseStatus::Ok, std::move(*value)};
        }

        case CommandType::Delete:
            if (engine_.del(command.key)) {
                return Response{ResponseStatus::Ok, {}};
            }
            return Response{ResponseStatus::NotFound, {}};
    }
    return Response{ResponseStatus::Error, "Unsupported command"};  // Unreachable for valid enums.
}

}  // namespace server
}  // namespace kv
